//! The single-writer worker pass.
//!
//! [`drain_ready`] is the embedded analog of the Postgres poll/dispatch loop.
//! It claims each ready activity task, runs its body, and applies the retry
//! policy. It also fires each due timer and appends the terminal
//! [`WorkflowEvent`]s to the canonical history.
//!
//! # Crash model — activity execution is at-least-once (by design)
//!
//! The claim (`BEGIN IMMEDIATE` → `RUNNING`) commits atomically. The finalize
//! in [`finalize_attempt`] also commits atomically: it records the
//! attempt and the terminal event, and marks the task `DONE` or requeues it.
//! The activity **body runs between them, outside any transaction**. `SQLite`
//! cannot hold its single write lock across arbitrary user I/O.
//! A crash after the body runs but before the finalize commits leaves the task
//! `RUNNING`. The next [`SqliteRuntime::open`](crate::SqliteRuntime::open)
//! calls [`reclaim_orphaned_running`](crate::queue::reclaim_orphaned_running),
//! which flips it back to `PENDING`, and the **body re-runs**. Write activity
//! bodies to be idempotent. A crash *after* the finalize commits sees a `DONE`
//! task and never re-runs the body. The finalize is transactional, so the
//! replayable log never records a half-completed activity.
//!
//! The cycle that schedules a task can claim and start it in its own
//! transaction. The drain then runs that body first, with no claim. A crash
//! before the body leaves the same `RUNNING` row. See
//! [`eager_start`](crate::eager_start).
//!
//! The finalize commit is always synced. The claim commit of a frozen task is
//! not: it only sets `RUNNING`, and each open undoes that. See [`ClaimSync`].
//!
//! # Retry model
//!
//! A *retryable* activity failure goes to the `harvest_activity_attempts`
//! audit table and the `attempt` counter of the task-queue row. It is **not**
//! appended to the replayable event log. Only the terminal outcome
//! (`ActivityCompleted`, or `ActivityFailed` after the last attempt) reaches
//! `harvest_events`. The Postgres engine does the same:
//! `queue::requeue_for_retry` stores the attempt error on the task row.
//!
//! Each attempt whose body runs also appends one `ActivityStarted` before the
//! body, as on Postgres. See [`record_start`]. Replay steps over it, and the
//! usage read counts it as one activity execution.

use std::collections::HashMap;
use std::task::Poll;

use autumn_harvest::builder::{DEFAULT_MAX_ACTIVITY_RESULT_BYTES, DEFAULT_RETRY_AFTER_CEILING};
use autumn_harvest::circuit_breaker::{
    AttemptOutcome, CircuitBreakerRegistry, CircuitTransition, DispatchDecision, DispatchToken,
};
use autumn_harvest::context::{ActivityIdentity, SharedState, StampedHeartbeat};
use autumn_harvest::fan_out::{STORED_RESULT_KEY, StoredResult};
use autumn_harvest::llm_ledger::LlmCall;
use autumn_harvest::policy::RetryPolicy;
use autumn_harvest::telemetry::{MetricsRecorder, emit_activity_panic, emit_circuit_transition};
use autumn_harvest::write_ledger::StagedWrites;
use autumn_harvest::{
    ActivityContext, ActivityExecId, ExecutionId, TimeoutType, TimerId, WorkflowCommand,
    WorkflowEvent, WorkflowHistoryPolicy,
};
use jiff::Timestamp;
use rusqlite::Connection;
use serde_json::Value;
use tokio::sync::mpsc;

use crate::dispatch;
use crate::eager_start::EagerTask;
use crate::error::SqliteResult;
use crate::queue::{self, ClaimedTask};
use crate::runtime::{ActivityRunner, ActivitySpec, ContextFn, LedgerActivityBody};
use crate::{session, store};

/// Run all ready work for `exec_id` at logical time `now`.
///
/// It drains ready activity tasks (bodies and retries) and fires due timers.
///
/// `failure_now` reads the crate clock seam at *finalize* time, when a body
/// returns (#1069). A policy retry's backoff thus anchors to the failure time,
/// not to the cycle-start `now`. With the stale `now`, a slow body would make
/// its retry ready too early, or at once if the body outran the delay. The
/// Postgres path also computes the delay after it handles the result. The loop
/// reads the seam once per activity. In `_as_of` simulation the seam returns
/// the fixed epoch, so `failure_now() == now` and behavior does not change.
///
/// Returns `true` if any terminal event was appended, so the workflow may have
/// made progress and should be re-run.
///
/// # Race settling — drain ONE branch at a time (issue #600, #1069)
///
/// An activity `ctx.race()` schedules all N branches in one suspension batch.
/// A drain-all pass would finish each branch before the workflow re-polls.
/// Then, when `settle_race` picks a winner and emits `CancelRaceLosers`, each
/// loser is already `DONE`. Its body already ran, for example a second
/// provider charge. That breaks the race contract: only the winner runs, and
/// pending losers are cancelled. It also diverges from Postgres. There, each
/// completion wakes the workflow (one NOTIFY, one poll), so the race settles
/// while the siblings are still pending.
///
/// The caller sets `settle_after_first_terminal` when an activity race is in
/// flight (see [`history_has_unsettled_activity_race`] and
/// [`commands_open_activity_race`]). The pass then stops at the first terminal
/// event. The outer `drive_one_cycle` loop re-polls the workflow before the
/// siblings drain. `settle_race` picks that branch as the winner and emits
/// `CancelRaceLosers`. That cancels the `PENDING` losers with a synthetic
/// `ActivityFailed`, and their bodies never run. A retry requeue appends no
/// terminal event, so it does not stop the pass. `false` keeps the drain-all
/// default. Fan-out (wait-all) and single or sequential activities never set
/// the flag, so their behavior does not change.
///
/// # The eager task
///
/// `eager` is the task that the cycle transaction of this drive started. It
/// is the first task that a claim would take, so its body runs first. See
/// [`eager_start`](crate::eager_start).
#[allow(clippy::too_many_arguments)]
pub async fn drain_ready(
    conn: &mut Connection,
    exec_id: ExecutionId,
    owner: &RunOwner<'_>,
    now: i64,
    // `+ Send + Sync` keeps the async `drive_one_cycle` future `Send` (clippy
    // `future_not_send`). The driver closures capture only a `Send + Sync`
    // `NowFn` `Arc` (wall clock) or a `Copy` `i64` (`_as_of`).
    failure_now: &(dyn Fn() -> i64 + Send + Sync),
    activities: &HashMap<String, ActivitySpec>,
    settle_after_first_terminal: bool,
    claim_sync: ClaimSync,
    eager: Option<Box<EagerTask>>,
) -> SqliteResult<bool> {
    let produced = drain_ready_tasks(
        conn,
        exec_id,
        owner,
        now,
        failure_now,
        activities,
        settle_after_first_terminal,
        claim_sync,
        eager,
    )
    .await?;
    Ok(fire_due_timers(conn, exec_id, now)? || produced)
}

/// Run each ready activity task of `exec_id` at logical time `now`, with
/// the rules of [`drain_ready`]. It fires no timer.
///
/// A drive of a run on a held queue calls it. That run runs no cycle, so
/// its timers wait for the resume. Its activity tasks of another queue run,
/// as a Postgres worker of that queue claims them in the hold.
///
/// Returns `true` if any terminal event was appended.
///
/// # Errors
///
/// Returns a persistence error.
#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
pub async fn drain_ready_tasks(
    conn: &mut Connection,
    exec_id: ExecutionId,
    owner: &RunOwner<'_>,
    now: i64,
    failure_now: &(dyn Fn() -> i64 + Send + Sync),
    activities: &HashMap<String, ActivitySpec>,
    settle_after_first_terminal: bool,
    claim_sync: ClaimSync,
    mut eager: Option<Box<EagerTask>>,
) -> SqliteResult<bool> {
    let mut produced = false;
    // The run had no other `PENDING` task when the cycle committed.
    let alone = eager.as_ref().is_some_and(|eager| eager.alone);

    // A retry requeues at `run_at = now`, so this loop re-claims it at once.
    // The whole retry sequence thus converges in one drain pass.
    //
    // Exception (issue #600): under an unsettled activity `ctx.race()`, break
    // at the first terminal event (see the fn doc). A retry never breaks.
    loop {
        // The only task of the run ended, so a claim would find nothing.
        if alone && produced {
            break;
        }
        // Claim the next ready task and freeze its resolved defaults in ONE
        // `BEGIN IMMEDIATE` transaction (issue #1068, #1080). Separate
        // transactions left a committed `RUNNING` row with no frozen defaults.
        // A crash there let `reclaim_orphaned_running` return it to `PENDING`,
        // still unfrozen. A re-registration under a changed spec then froze the
        // NEW defaults, which altered the contract of a claimed task. One
        // transaction makes that state unreachable. Either both commit, or the
        // row stays `PENDING` and unfrozen until its first real claim.
        //
        // The transaction covers the claim scan, its gate writes and the
        // freeze. It commits BEFORE the body runs. So the write lock stays
        // short, and the body stays at-least-once, outside any transaction.
        //
        // `claim_sync` says whether that commit is synced. See [`ClaimSync`].
        //
        // Read a fresh clock here, not the cycle-start `now` (#1069). An
        // earlier body in this pass can use real time, so this task's deadline
        // can elapse while it waits. With the stale `now`, the body would run,
        // and the finalize recheck would catch it only after the side effect.
        // A token debit at the stale `now` would also refill the bucket too
        // early. In `_as_of` simulation `failure_now() == now`, so nothing
        // changes. A clock that steps back never reads before `now`.
        let claim_now = failure_now().max(now);
        // An eager task is claimed and started already. The cycle that
        // started it applied the gates of a claim.
        let started = eager.take().map(|eager| eager.task);
        let is_started = started.is_some();
        let claimed = if let Some(task) = started {
            let spec = crate::runtime::activity_spec(activities, &task.name);
            Some((task, spec, claim_sync))
        } else {
            claim_ready(conn, exec_id, now, claim_now, activities, owner, claim_sync)?
        };
        let Some((task, spec, sync)) = claimed else {
            break;
        };
        owner.metrics.record_shard_dispatched(owner.shard_label);
        let (task, decode_failure) = decode_claimed(owner.codecs, task);
        let gate = session_gate(conn, exec_id, &task, spec, owner, failure_now)?;
        let (session::Gate::Admit, Some(spec)) = (gate, spec) else {
            let settled = gate == session::Gate::Settled(true);
            produced |= settled;
            if settled && settle_after_first_terminal {
                break;
            }
            continue;
        };

        // Enforce the total (cross-retry) schedule-to-close deadline BEFORE
        // the body runs (issue #378, #1069). A task drained after its absolute
        // deadline must not run and then record a result past the cap. The
        // Postgres timeout scanner does the same for a `PENDING` row. Seal it
        // `ActivityTimedOut { ScheduleToClose }` and move on. The retry path
        // in `finalize_within_tx` covers a body that keeps failing past the
        // deadline. The claim read `claim_now`, so the gates and this check
        // see one clock. A started task has met its start budget, so only its
        // total deadline applies.
        let bound = if is_started {
            schedule_to_close_exceeded(claim_now, task.schedule_to_close_at)
                .then_some(TimeoutType::ScheduleToClose)
        } else {
            passed_bound(&task, claim_now)
        };
        if let Some(bound) = bound {
            finalize_activity_timeout(conn, exec_id, &task, bound)?;
            produced = true;
            if settle_after_first_terminal {
                break;
            }
            continue;
        }

        // Ask the breaker after the deadline checks, as Postgres does. An open
        // breaker runs no body. An admitted task and a `FailFast` short
        // circuit record a start here. No other task does. See
        // [`breaker_admit`]. A started task has no breaker and has its start.
        let admitted = if is_started {
            admit_started(conn, &task, owner)?
        } else {
            breaker_admit(conn, exec_id, &task, spec, owner, claim_now, sync)?
        };
        let mut ticket = match admitted {
            BreakerAdmit::Run(ticket) => ticket,
            BreakerAdmit::Deferred | BreakerAdmit::Lost => continue,
            BreakerAdmit::Failed => {
                produced = true;
                if settle_after_first_terminal {
                    break;
                }
                continue;
            }
        };

        // Honor the declared or per-call retry cap (#1069). The context reports
        // it, so resolve it before the body runs.
        let max_attempts = resolved_max_attempts(&task, spec);

        // A cell that does not decode ends the attempt before its body, as
        // the Postgres `fail_attempt_before_handler` does. The breaker hears
        // a cancel, not a failure. The downstream never got the call.
        let before_body = decode_failure.is_some();
        let BodyRun {
            result,
            llm_calls,
            staged_writes,
            elapsed,
            silent,
        } = if let Some(failure) = decode_failure {
            ticket.cancel();
            BodyRun::refused(failure)
        } else {
            let run = run_body(conn, exec_id, owner, &task, spec, claim_now, max_attempts).await?;
            // Each attempt that ran counts a contained panic once, before any
            // write of its result, as on Postgres. It names the queue of the
            // task.
            emit_activity_panic(owner.metrics.as_ref(), &task.name, &task.queue, &run.result);
            run
        };
        // A silent attempt times out with `Heartbeat`, as on Postgres. That
        // timeout retries per the retry policy. See
        // [`finalize_silent_attempt`].
        if silent {
            ticket.finish_and_record(AttemptOutcome::RetryableFailure, owner.metrics.as_ref());
            record_timed_out_attempt(owner.recorder(), &task, elapsed, TimeoutType::Heartbeat);
            let finalize_now = failure_now();
            let settled = finalize_silent_attempt(
                conn,
                exec_id,
                &task,
                max_attempts,
                (now, finalize_now),
                Opening::Inline,
            )?;
            record_retry(owner.metrics.as_ref(), &task, settled);
            if settled.produced() {
                produced = true;
                if settle_after_first_terminal {
                    break;
                }
            }
            continue;
        }

        // Enforce the start-to-close timeout (#1069) when the scheduling command
        // set one (`start_to_close_override`, stored on the task row). A
        // single-writer runtime cannot cancel a synchronous body mid-flight. So
        // an overrun fails the attempt after the body, in place of its result.
        // It retries per the retry policy, as the Postgres timeout enforcer
        // retries it (ADR 0005). The last attempt records
        // `ActivityTimedOut { StartToClose }`. The workflow sees
        // `HistoryMatch::TimedOut` and takes its own timeout branch. The check
        // runs before the normal finalize, so the returned value does not
        // matter. Replay never re-runs the body, so timing that varies across a
        // crash rerun cannot change a committed history.
        //
        // Read the clock seam after the body returns (#1069). A policy retry's
        // backoff counts from this instant, not from the cycle-start `now`.
        let finalize_now = failure_now();

        // Recheck the total (cross-retry) schedule-to-close deadline at
        // finalize time, for an Ok or an Err result (issue #378, #1069). This
        // decision comes before the branches in `finalize_attempt`.
        // The pre-body check read the clock at claim time, and the deadline may
        // elapse while the body runs. The Postgres timeout scanner
        // (`find_timed_out_tasks` with `TimeoutReason::ScheduleToClose`) times
        // out a RUNNING row whatever its result. A late result then finds the task no longer
        // RUNNING. This backend has no scanner, so it seals
        // `ActivityTimedOut { ScheduleToClose }` inline. An Ok-only recheck
        // left two holes:
        //   - A non-retryable or final-attempt Err past the deadline became an
        //     ordinary `ActivityFailed`, not a timeout.
        //   - A zero-delay retry whose deadline elapsed mid-body re-ran past the
        //     cap. The `finalize_within_tx` check compares the next `run_at`,
        //     which is the stale cycle `now`, against the deadline.
        // The post-body `finalize_now` catches both. The `finalize_within_tx`
        // check still covers a positive backoff whose `run_at` lands at or after
        // a deadline that has not elapsed yet. A total deadline timeout is
        // terminal and not retried. The body already ran, so this only selects
        // the terminal event, as the Postgres scanner does when it wins the
        // race. The `continue` skips `finalize_attempt`, so nothing records a
        // second outcome.
        //
        // The start-to-close check comes first, so an overrun of both records
        // `StartToClose`, as before.
        if let Some(timeout) = post_body_timeout(elapsed, &task, finalize_now) {
            ticket.finish_and_record(AttemptOutcome::RetryableFailure, owner.metrics.as_ref());
            record_timed_out_attempt(owner.recorder(), &task, elapsed, timeout.clone());
            let settled = finalize_timed_out_attempt(
                conn,
                exec_id,
                &task,
                max_attempts,
                (now, finalize_now),
                timeout,
                Opening::Inline,
            )?;
            record_retry(owner.metrics.as_ref(), &task, settled);
            if settled.produced() {
                produced = true;
                if settle_after_first_terminal {
                    break;
                }
            }
            continue;
        }

        ticket.finish_and_record(breaker_outcome(&task, &result), owner.metrics.as_ref());
        // The attempt counts after the finalize, which can refuse a result.
        let body = result.as_ref().map(|_| Value::Null).map_err(Clone::clone);
        let finalized = finalize_body_result(
            conn,
            exec_id,
            owner.result_store,
            &task,
            max_attempts,
            (now, finalize_now, elapsed, failure_now),
            result,
            &llm_calls,
            (staged_writes, Opening::Inline),
        )
        .await?;
        let counted = finalized.counted(&body);
        record_attempt(owner.recorder(), &task, elapsed, &counted, before_body);
        let settled = finalized.settled;
        record_retry(owner.metrics.as_ref(), &task, settled);
        if settled.produced() {
            produced = true;
            // Under an unsettled race, stop at a terminal event so the workflow
            // cancels the losers before they drain (issue #600). A retryable
            // failure returns `false` and keeps the pass draining.
            if settle_after_first_terminal {
                break;
            }
        }
    }

    Ok(produced)
}

/// Fire each due timer of `exec_id`, oldest deadline first. Returns
/// whether one fired.
///
/// A drain calls it last. A run that another process decides calls it
/// before its publish, so a parked run wakes at its timer.
///
/// # Errors
///
/// Returns a persistence error.
pub fn fire_due_timers(
    conn: &mut Connection,
    exec_id: ExecutionId,
    now: i64,
) -> SqliteResult<bool> {
    // A run that waits for a mutex fires no timer. Its `MutexGranted` must
    // land at a clean replay cursor, so a `TimerFired` cannot come first.
    // The timer fires on the pass after the grant.
    if crate::mutex::is_waiting(conn, exec_id)? {
        return Ok(false);
    }
    let mut fired = false;
    // Each timer append and mark is atomic (see `fire_timer`).
    for timer_id in queue::due_timers(conn, exec_id, now)? {
        fire_timer(conn, exec_id, &timer_id)?;
        fired = true;
    }
    Ok(fired)
}

/// What a serving process runs one remote attempt with.
pub struct RemoteServe<'a> {
    /// The codecs of the serving process. They decode the stored input,
    /// checkpoint and context headers of the task.
    pub codecs: &'a autumn_harvest::payload_codec::PayloadCodecs,
    /// The body of the activity.
    pub handler: &'a ContextFn,
    /// The app state that `ctx.state::<T>()` reads.
    pub state: &'a SharedState,
    /// The worker id of the serving process. The start names it.
    pub worker_id: &'a str,
    /// The circuit breakers of the serving process. The inline drain of the
    /// process shares them.
    pub breakers: &'a CircuitBreakerRegistry,
    /// The start that the file of the run admitted.
    pub admission: &'a crate::remote_task::RemoteAdmission,
    /// The recorder of the serving process. The attempt, the panic and the
    /// breaker metrics of the attempt record on it, and so does
    /// `ctx.metrics()` in the body.
    pub metrics: &'a std::sync::Arc<dyn MetricsRecorder>,
    /// The build id of the serving process. The attempt metrics name it.
    pub worker_build: &'a str,
    /// The outlier window of the serving process. The attempt counts in it,
    /// as a Postgres worker counts each task that it runs. `None` counts
    /// nothing.
    pub task_outcomes: Option<&'a autumn_harvest::worker_outlier::TaskOutcomeWindow>,
    /// The write ledger switch of the serving process. `None` stages no
    /// entry. The driver of the run stores the staged entries.
    pub write_ledger: Option<&'a std::sync::Arc<autumn_harvest::write_ledger::WriteLedgerConfig>>,
    /// Where the live chunks of the body go. `None` drops them.
    pub progress:
        Option<std::sync::Arc<dyn autumn_harvest::activity_progress::ActivityProgressSink>>,
    /// The declared result cap of the activity in the registry of the
    /// serving process. The result carries it, and the driver checks the
    /// result against it, as an inline finalize reads its own registry.
    pub max_result_bytes: Option<u64>,
}

/// Run one remote attempt of `task`, as a serving process, after the file
/// of its run admitted the start.
///
/// The steps after the claim are those of an inline attempt:
///
/// 1. The breaker of the serving process admits the call, with the rule
///    of the inline drain. An open `Defer` breaker returns a deferral that
///    spends no attempt. An open `FailFast` breaker returns the
///    `CircuitOpen` failure. Neither runs the body, and the rate token of
///    the start goes back.
/// 2. The codecs decode the stored input, checkpoint and context headers.
///    A cell that does not decode fails the attempt, and the body never
///    runs.
/// 3. The body runs with the context of an inline attempt and the LLM
///    budget of the admission. `beat` gets the latest heartbeat of each
///    poll.
/// 4. The breaker hears the outcome, as for an inline attempt. A silent
///    attempt and a start-to-close overrun count as retryable failures.
///    An attempt past the total deadline of the publish counts nothing
///    here. The serving process cannot see a workflow pause, which moves
///    that deadline. The result says so, and the driver counts the attempt
///    by the deadline in force, see
///    [`RemoteResult::past_publish_close`](crate::remote_task::RemoteResult::past_publish_close).
///
/// The serving process records the metrics of the attempt on its own
/// recorder, with its build. These are the attempt, a contained panic, each
/// breaker transition and each deferral. An attempt past the total deadline
/// of the publish records on the driver instead, by the deadline in force.
/// A short circuit of an open `FailFast` breaker and a cell that does not
/// decode count as failed attempts, as inline. The driver records the retry
/// when its finalize puts the task back. The body gets the write ledger
/// switch and the progress sink of the serving process. The result carries the staged entries of a completed
/// body, and the driver stores them with the completion.
///
/// The result holds plain values, the LLM calls of the body, the last
/// heartbeat, the real runtime and whether the attempt broke its heartbeat
/// timeout. The serving process seals it with
/// [`remote_wire::seal_result`](crate::remote_wire::seal_result). The
/// driver of the file applies it with
/// [`SqliteRuntime::apply_remote_result`](crate::SqliteRuntime::apply_remote_result).
///
/// A result past the depth cap fails here, as an inline result does.
pub async fn run_remote_task(
    task: &crate::remote_task::RemoteTask,
    serve: &RemoteServe<'_>,
    beat: &mut (dyn FnMut(&Value) + Send),
) -> crate::remote_task::RemoteResult {
    let (result, records) = run_remote_task_held(task, serve, beat).await;
    if let Some(records) = records {
        records.commit();
    }
    result
}

/// The metrics and the breaker outcome of one remote body that ended. They
/// wait until the serving process knows who owns the attempt.
///
/// A market expiry can take the claim while the body runs. The driver then
/// records the timed-out attempt and counts its breaker. So the serving
/// process calls [`commit`](Self::commit) only when its post took the
/// result, or when no expiry took the claim. Otherwise it calls
/// [`discard`](Self::discard), as a Postgres worker records nothing for a
/// claim that a timeout took. A drop is a discard.
#[must_use = "the records of a body record nothing until a commit"]
pub struct RemoteRecords<'s> {
    metrics: &'s dyn MetricsRecorder,
    build: &'s str,
    name: String,
    queue: String,
    /// The real runtime and the failure of the attempt metric, if any.
    attempt: Option<(std::time::Duration, Option<(String, bool)>)>,
    ticket: BreakerTicket<'s>,
    /// The outlier window of the serving process. The body ran here, so it
    /// counts here after a commit or a discard.
    outcomes: Option<&'s autumn_harvest::worker_outlier::TaskOutcomeWindow>,
    /// The breaker outcome. `None` gives the dispatch back with no count.
    breaker: Option<AttemptOutcome>,
}

impl RemoteRecords<'_> {
    /// Record the attempt metric, then report the breaker outcome and
    /// record its transition, on the recorder of the serving process.
    pub fn commit(mut self) {
        if let Some((elapsed, failure)) = self.attempt.take() {
            let recorder = AttemptRecorder {
                metrics: self.metrics,
                build: self.build,
                outcomes: self.outcomes,
            };
            emit_attempt_of(
                recorder,
                (&self.name, &self.queue),
                elapsed,
                failure.as_ref(),
            );
        }
        match self.breaker.take() {
            Some(outcome) => {
                let transition = self.ticket.report(outcome);
                emit_circuit_transition(self.metrics, &self.ticket.name, transition);
            }
            None => self.ticket.cancel(),
        }
    }

    /// Record no attempt metric, because a reclaim on the driver recorded
    /// the attempt as timed out. The reclaim reports nothing to a breaker,
    /// so this process reports the timeout as a retryable failure. The
    /// outlier window still counts the body, because only this process ran
    /// it. See [`reclaim_records_attempt`].
    pub fn hand_over_attempt(mut self) {
        if let (Some(window), Some((elapsed, failure))) = (self.outcomes, self.attempt.take()) {
            window.record(failure.is_some(), elapsed);
        }
        let transition = self.ticket.report(AttemptOutcome::RetryableFailure);
        emit_circuit_transition(self.metrics, &self.ticket.name, transition);
    }

    /// Record no metric. The breaker gets its dispatch back with no count.
    /// The outlier window still counts the body, because only this process
    /// ran it.
    pub fn discard(mut self) {
        if let (Some(window), Some((elapsed, failure))) = (self.outcomes, self.attempt.take()) {
            window.record(failure.is_some(), elapsed);
        }
        self.ticket.cancel();
    }
}

/// Run one remote attempt of `task`, as [`run_remote_task`] does, and hold
/// the metrics and the breaker outcome of a body that ran.
///
/// A short circuit, a deferral and a cell that does not decode record at
/// once and hold nothing, because no body ran. Each other attempt returns
/// its [`RemoteRecords`]. The caller commits them after its post.
pub async fn run_remote_task_held<'s>(
    task: &crate::remote_task::RemoteTask,
    serve: &RemoteServe<'s>,
    beat: &mut (dyn FnMut(&Value) + Send),
) -> (crate::remote_task::RemoteResult, Option<RemoteRecords<'s>>) {
    run_remote_task_cut(task, serve, beat, None).await
}

/// What a serving process reports to the breaker of a remote body that it
/// cuts, see [`run_remote_task_cuttable`].
///
/// A drop of the body future gives the breaker its dispatch back with no
/// count by default. A stop and a drain cut the body that way, because the
/// call did not fail. But a sweep can reclaim the claim of a task with a
/// heartbeat or a start-to-close timeout while the body runs. The reclaim on
/// the driver records the attempt as timed out and reports nothing to a
/// breaker. The next fence check of the serving process then cuts the body,
/// and no records come. So the serving process marks the cut first, and the
/// drop reports the timeout as a retryable failure.
#[derive(Debug, Default)]
pub struct CutReport(std::sync::atomic::AtomicBool);

impl CutReport {
    /// Report a retryable failure to the breaker when the body drops before
    /// its end.
    pub fn fail_on_cut(&self) {
        self.0.store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// Whether [`fail_on_cut`](Self::fail_on_cut) ran.
    #[must_use]
    pub fn fails(&self) -> bool {
        self.0.load(std::sync::atomic::Ordering::SeqCst)
    }
}

/// Run one remote attempt of `task`, as [`run_remote_task_held`] does. A
/// drop of the body before its end reports to the breaker what `cut` says.
pub async fn run_remote_task_cuttable<'s>(
    task: &crate::remote_task::RemoteTask,
    serve: &RemoteServe<'s>,
    beat: &mut (dyn FnMut(&Value) + Send),
    cut: &'s CutReport,
) -> (crate::remote_task::RemoteResult, Option<RemoteRecords<'s>>) {
    run_remote_task_cut(task, serve, beat, Some(cut)).await
}

/// The ticket of a running remote body. A drop before the body ends
/// reports what its [`CutReport`] says.
struct CutGuard<'s> {
    ticket: Option<BreakerTicket<'s>>,
    cut: Option<&'s CutReport>,
    metrics: &'s dyn MetricsRecorder,
}

impl<'s> CutGuard<'s> {
    /// The ticket, for a body that ended. A later drop reports nothing.
    const fn take(&mut self) -> Option<BreakerTicket<'s>> {
        self.ticket.take()
    }
}

impl Drop for CutGuard<'_> {
    fn drop(&mut self) {
        let Some(mut ticket) = self.ticket.take() else {
            return;
        };
        if self.cut.is_some_and(CutReport::fails) {
            let transition = ticket.report(AttemptOutcome::RetryableFailure);
            emit_circuit_transition(self.metrics, &ticket.name, transition);
        }
        // Else the drop of the ticket gives the dispatch back.
    }
}

/// The body of [`run_remote_task_held`] and [`run_remote_task_cuttable`].
async fn run_remote_task_cut<'s>(
    task: &crate::remote_task::RemoteTask,
    serve: &RemoteServe<'s>,
    beat: &mut (dyn FnMut(&Value) + Send),
    cut: Option<&'s CutReport>,
) -> (crate::remote_task::RemoteResult, Option<RemoteRecords<'s>>) {
    use crate::remote_task::RemoteResult;
    let claim_now = Timestamp::now().as_millisecond();
    let stored = task.to_claimed();
    let recorder = AttemptRecorder {
        metrics: serve.metrics.as_ref(),
        build: serve.worker_build,
        outcomes: serve.task_outcomes,
    };
    let mut guard = match remote_gate(task, &stored, serve, claim_now) {
        Ok(ticket) => CutGuard {
            ticket: Some(ticket),
            cut,
            metrics: serve.metrics.as_ref(),
        },
        Err(short_circuit) => return (*short_circuit, None),
    };
    let (claimed, decode_failure) = decode_claimed(serve.codecs, stored);
    let headers = match crate::remote_wire::open_task_headers(serve.codecs, task) {
        Ok(headers) => Some(headers),
        Err(error) => {
            tracing::warn!(
                task_id = %task.task_id,
                error_kind = autumn_harvest::codec_rotation::sweep_error_kind(&error),
                "the context headers of a remote task could not be decoded"
            );
            None
        }
    };
    let (Some(context_headers), None) = (headers, decode_failure.as_ref()) else {
        // The downstream never got the call.
        if let Some(mut ticket) = guard.take() {
            ticket.cancel();
        }
        let failed = Err(decode_failure.unwrap_or_else(payload_decode_failure));
        record_attempt(recorder, &claimed, std::time::Duration::ZERO, &failed, true);
        return (
            RemoteResult::without_body(task, serve.worker_id, failed),
            None,
        );
    };
    let labels = HashMap::new();
    let defaults = autumn_harvest::run_defaults::RunDefaultsCache::new();
    let owner = remote_owner(task, serve, &context_headers, (&labels, &defaults));
    let (ctx, heartbeats) =
        activity_context(task.exec_id, &owner, &claimed, claim_now, task.max_attempts);
    // The file read the spend at the start, as the inline claim reads it.
    let ctx = match serve.admission.llm_budget {
        Some(budget) => ctx.with_llm_budget(budget.into()),
        None => ctx,
    };
    let mut last = None;
    let started = std::time::Instant::now();
    let run = {
        let mut sink = |details: &Value| {
            last = Some(details.clone());
            beat(details);
        };
        run_handler(&mut sink, serve.handler, (ctx, heartbeats), &claimed).await
    };
    let elapsed = started.elapsed();
    // Each attempt that ran counts a contained panic once, as inline.
    emit_activity_panic(serve.metrics.as_ref(), &task.name, &task.queue, &run.result);
    let outcome = autumn_harvest::payload_depth::refuse_deep_result(&task.name, run.result);
    let counted = remote_counted_outcome(task, serve, &outcome);
    let timed_out = post_body_timeout(elapsed, &claimed, Timestamp::now().as_millisecond());
    // The total deadline of the task is the copy of the publish. The serving
    // process cannot see a workflow pause or the move of a resume. So an
    // attempt past that deadline counts nothing here, and records no attempt
    // metric. The driver counts and records it by the deadline in force, as
    // the Postgres timeout enforcer counts a timeout of a started handler,
    // see `record_deferred_attempt`.
    // A heartbeat and a start-to-close timeout do not depend on a pause, so
    // they record here, as the Postgres worker of the body records them.
    let attempt_overrun = run.silent || start_to_close_exceeded(elapsed, claimed.start_to_close_ms);
    let past_publish_close = !attempt_overrun && timed_out == Some(TimeoutType::ScheduleToClose);
    // Only the end of the body takes the ticket, so it is always here.
    let ticket = guard
        .take()
        .unwrap_or_else(|| BreakerTicket::untracked(serve.breakers));
    let records = hold_records(
        serve,
        task,
        (&claimed, ticket),
        (&outcome, &counted),
        (elapsed, run.silent, attempt_overrun, timed_out),
    );
    let llm_calls = crate::llm_ledger::fill_unset_latency(run.llm_calls, elapsed);
    // Only a completion stores its entries, as inline.
    let staged_writes = match (&outcome, run.staged_writes) {
        (Ok(_), Some(staged)) => staged.to_wire(),
        _ => Vec::new(),
    };
    let result = RemoteResult {
        staged_writes,
        result_cap: Some(crate::remote_task::ServedResultCap {
            max_result_bytes: serve.max_result_bytes,
        }),
        heartbeat: last,
        elapsed_ms: u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX),
        silent: run.silent,
        llm_calls: llm_calls
            .iter()
            .map(crate::remote_task::RemoteLlmCall::from)
            .collect(),
        past_publish_close,
        served_build: serve.worker_build.to_owned(),
        ..RemoteResult::without_body(task, serve.worker_id, outcome)
    };
    (result, Some(records))
}

/// The records that a remote body of `task` holds until its post answers,
/// see [`RemoteRecords`]. A body past the total deadline of its publish
/// counts in the outlier window at once, and holds no attempt metric and
/// no breaker outcome.
fn hold_records<'s>(
    serve: &RemoteServe<'s>,
    task: &crate::remote_task::RemoteTask,
    (claimed, ticket): (&ClaimedTask, BreakerTicket<'s>),
    (outcome, counted): (&Result<Value, String>, &Result<Value, String>),
    (elapsed, silent, attempt_overrun, timed_out): (
        std::time::Duration,
        bool,
        bool,
        Option<TimeoutType>,
    ),
) -> RemoteRecords<'s> {
    let past_publish_close = !attempt_overrun && timed_out == Some(TimeoutType::ScheduleToClose);
    if past_publish_close {
        // The driver records the attempt metric by the deadline in force.
        // The outlier window still counts the body here, because only this
        // process ran it. A slow body past its deadline then still counts
        // against this process.
        if let Some(window) = serve.task_outcomes {
            window.record(counted.is_err(), elapsed);
        }
    }
    RemoteRecords {
        metrics: serve.metrics.as_ref(),
        build: serve.worker_build,
        name: task.name.clone(),
        queue: task.queue.clone(),
        attempt: held_attempt(
            claimed,
            elapsed,
            (silent, past_publish_close, timed_out),
            counted,
        ),
        ticket,
        outcomes: serve.task_outcomes,
        breaker: if past_publish_close {
            None
        } else if attempt_overrun {
            Some(AttemptOutcome::RetryableFailure)
        } else {
            Some(breaker_outcome(claimed, outcome))
        },
    }
}

/// The attempt metric that a remote body of `task` holds: its runtime and
/// its failure. A silent body failed on its heartbeat timeout. A body past
/// the total deadline of its publish holds none, because the driver
/// records it by the deadline in force.
fn held_attempt(
    task: &ClaimedTask,
    elapsed: std::time::Duration,
    (silent, past_publish_close, timed_out): (bool, bool, Option<TimeoutType>),
    outcome: &Result<Value, String>,
) -> Option<(std::time::Duration, Option<(String, bool)>)> {
    if past_publish_close && !silent {
        return None;
    }
    let failure = match (silent, timed_out) {
        (true, _) => Some(timeout_failure(task, TimeoutType::Heartbeat)),
        (false, Some(timeout)) => Some(timeout_failure(task, timeout)),
        (false, None) => attempt_failure(task, outcome, false),
    };
    Some((elapsed, failure))
}

/// The outcome that the attempt metric and the outlier window of a serving
/// process count for the body `outcome` of `task`.
///
/// The driver refuses a result past its caps. The serving process counts
/// that refusal, as inline. The result still carries the body outcome, and
/// the driver decides with its own facts.
fn remote_counted_outcome(
    task: &crate::remote_task::RemoteTask,
    serve: &RemoteServe<'_>,
    outcome: &Result<Value, String>,
) -> Result<Value, String> {
    match outcome {
        Ok(output) => size_refusal(
            &task.name,
            serve.max_result_bytes,
            task.result_offload_bytes,
            output,
        )
        .map_or(Ok(Value::Null), Err),
        Err(error) => Err(error.clone()),
    }
}

/// The deadline that the remote task `task` passed at `now`, if any.
///
/// A serving process reads it before the body runs. A task past its
/// deadline then runs no body. The rule is [`passed_bound`], the rule of
/// the inline claim.
#[must_use]
pub fn remote_task_bound(task: &crate::remote_task::RemoteTask, now: i64) -> Option<TimeoutType> {
    passed_bound(&task.to_claimed(), now)
}

/// The total deadline that the admitted remote task `task` passed at `now`,
/// if any.
///
/// A serving process reads it after its admission wait, before the body
/// runs. The admission started the task, so its start deadline no longer
/// applies, as for a claimed task in
/// [`expire_remote_task`](crate::SqliteRuntime::expire_remote_task).
///
/// The serving process reads the deadline of the publish, and it cannot
/// see a workflow pause. So a claim past that deadline runs no body and
/// goes back unrun. The driver then applies the deadline in force, see
/// [`return_unrun_remote_task`](crate::SqliteRuntime::return_unrun_remote_task).
/// A paused run times out nothing there, and its task waits for the resume.
#[must_use]
pub const fn admitted_task_bound(
    task: &crate::remote_task::RemoteTask,
    now: i64,
) -> Option<TimeoutType> {
    if schedule_to_close_exceeded(now, task.schedule_to_close_at) {
        Some(TimeoutType::ScheduleToClose)
    } else {
        None
    }
}

/// How the finalize transaction of one attempt opens.
///
/// An inline attempt committed its start before its body. A remote attempt
/// commits its start, the refund of a short circuit and its last heartbeat
/// in the finalize transaction. So a settle that fails writes none of them,
/// and a retry of the same result writes each one once.
#[derive(Clone, Copy)]
enum Opening<'a> {
    /// The claim must still be current. Nothing else is written.
    Inline,
    /// The remote claim of `result` must still be current. `now` is the
    /// clock of the refund. `opened` turns `true` when the claim was
    /// current, so the caller knows that the finalize took it.
    Remote {
        result: &'a crate::remote_task::RemoteResult,
        now: i64,
        opened: &'a std::sync::atomic::AtomicBool,
    },
}

impl Opening<'_> {
    /// Check the claim of `task` in the transaction `tx`, and write the
    /// first steps of the finalize. Returns `false` when the claim is no
    /// longer current. Then nothing is written.
    fn open(self, tx: &Connection, task: &ClaimedTask) -> SqliteResult<bool> {
        let Self::Remote {
            result,
            now,
            opened,
        } = self
        else {
            return queue::claim_is_current(tx, &task.task_id, task.attempt);
        };
        let Some((exec_id, stored)) = crate::remote_task::fenced(tx, &result.key())? else {
            return Ok(false);
        };
        if result.short_circuit {
            refund_remote_token(tx, &stored, now)?;
        }
        append_start(tx, exec_id, &stored, &result.worker_id)?;
        if let Some(details) = &result.heartbeat {
            queue::record_heartbeat(tx, &stored.task_id, details)?;
        }
        // The driver records this attempt after the commit, see
        // `settle_deferred_attempt`. The mark keeps a later settle from
        // recording it again.
        if result.past_publish_close {
            crate::remote_task::mark_attempt_recorded(tx, &stored.task_id)?;
        }
        opened.store(true, std::sync::atomic::Ordering::Relaxed);
        Ok(true)
    }
}

/// Finalize the result of a remote attempt in the file of `conn`.
///
/// The steps are those of an inline attempt after its body. The fence comes
/// first: the task must be `RUNNING` as a remote task, at the attempt and
/// the reclaim count of the result. A result of any other claim changes
/// nothing. A silent attempt times out with `Heartbeat`, an overrun times
/// out, and any other result takes the normal finalize. The finalize checks
/// the fence again. The start of the attempt, with the worker of the
/// result, and its last heartbeat commit in the finalize transaction, see
/// [`Opening`]. So the market can settle a result again after a failed
/// settle, and the start and the refund land once.
///
/// `store` is the payload store of the result writer. `failure_now` is the
/// clock of the runtime. Returns the run of the task when the claim was
/// current, else `None`.
///
/// `local` holds the recorder and the write ledger switch of the driver. A
/// retry that the finalize writes records `harvest.activity.retries` on the
/// recorder. The driver also records the attempt past the total deadline of
/// its publish, see [`record_deferred_attempt`]. A cancel, a reset, an
/// operator fail-now or a close of the run can take that claim first. The
/// driver then records the outcome of the body, once, see
/// [`record_taken_attempt`]. The serving process recorded each other metric
/// of the attempt. The staged entries of a
/// completion are stored under the switch, after the check of
/// [`crate::write_ledger::from_remote`].
pub async fn apply_remote(
    conn: &mut Connection,
    activities: &HashMap<String, ActivitySpec>,
    (store, local): (Option<ResultStore<'_>>, RemoteApplyLocal<'_>),
    result: &crate::remote_task::RemoteResult,
    failure_now: &(dyn Fn() -> i64 + Send + Sync),
) -> SqliteResult<Option<ExecutionId>> {
    if let Some(until) = result.deferred_until {
        return defer_remote(conn, result, until, failure_now());
    }
    let Some((exec_id, mut task)) = crate::remote_task::fenced(conn, &result.key())? else {
        record_taken_attempt(conn, local.metrics, result)?;
        return Ok(None);
    };
    // The run can be paused while the body runs, since the fence accepts a
    // `PAUSED` run. Then no total deadline applies, as on Postgres.
    refresh_close_deadline(conn, &mut task)?;
    let breaker = DriverBreaker {
        breakers: local.breakers,
        metrics: local.metrics,
        name: &task.name,
    };
    let opened = std::sync::atomic::AtomicBool::new(false);
    let opening = Opening::Remote {
        result,
        now: failure_now(),
        opened: &opened,
    };
    // The serving process ran the body, so its cap wins, as inline.
    let registered =
        crate::runtime::activity_spec(activities, &task.name).map(|spec| &spec.dispatch);
    task.dispatch = task.dispatch.with_remote_cap(result.result_cap, registered);
    // An open `FailFast` breaker fails the task at once, as inline.
    let max_attempts = if result.short_circuit {
        1
    } else {
        task.max_attempts.unwrap_or(1).max(1)
    };
    let now = failure_now();
    if result.silent {
        let settled =
            finalize_silent_attempt(conn, exec_id, &task, max_attempts, (now, now), opening)?;
        record_retry(local.metrics, &task, settled);
        return Ok(Some(exec_id));
    }
    let elapsed = std::time::Duration::from_millis(result.elapsed_ms);
    // The serving process counted a retryable failure of the body only when
    // it read the deadline of the publish as open.
    let body_failed = breaker_outcome(&task, &result.outcome) == AttemptOutcome::RetryableFailure;
    let serving_counted = !result.past_publish_close && body_failed;
    if let Some(timeout) = post_body_timeout(elapsed, &task, now) {
        let total = timeout == TimeoutType::ScheduleToClose;
        let settled = finalize_timed_out_attempt(
            conn,
            exec_id,
            &task,
            max_attempts,
            (now, now),
            timeout.clone(),
            opening,
        )?;
        record_retry(local.metrics, &task, settled);
        // The serving process counted a start-to-close overrun. A total
        // deadline timeout counts here once, as the Postgres timeout
        // enforcer counts a timeout of a started handler.
        if total && !serving_counted {
            breaker.count_failure();
        }
        settle_deferred_attempt(
            conn,
            local.metrics,
            (&task, opened.load(std::sync::atomic::Ordering::Relaxed)),
            result,
            Err(timeout),
        )?;
        return Ok(Some(exec_id));
    }
    let llm_calls: Vec<LlmCall> = result.llm_calls.iter().map(LlmCall::from).collect();
    let staged_writes = crate::write_ledger::from_remote(
        local.write_ledger,
        autumn_harvest::write_ledger::AttemptIdentity::new(
            exec_id,
            task.activity_id,
            &task.name,
            task.attempt.saturating_add(1),
        ),
        &result.staged_writes,
    );
    let finalized = finalize_body_result(
        conn,
        exec_id,
        store,
        &task,
        max_attempts,
        (now, now, elapsed, failure_now),
        result.outcome.clone(),
        &llm_calls,
        (staged_writes, opening),
    )
    .await?;
    let settled = finalized.settled;
    // A pause moved the deadline, and the result lands. A retryable failure
    // still counts once, as the breaker of a Postgres worker counts it. The
    // count follows the commit, so a failed settle counts nothing, and its
    // retry counts once. A lost claim counts nothing, as on Postgres.
    if result.past_publish_close && body_failed && settled != Finalized::Quiet {
        breaker.count_failure();
    }
    settle_deferred_attempt(
        conn,
        local.metrics,
        (&task, opened.load(std::sync::atomic::Ordering::Relaxed)),
        result,
        Ok(&finalized.counted(&result.outcome)),
    )?;
    record_retry(local.metrics, &task, settled);
    Ok(Some(exec_id))
}

/// Record the attempt metrics of a remote attempt past the total deadline
/// of its publish, on the recorder of the driver. Any other result records
/// nothing here.
///
/// The serving process cannot see a workflow pause, so it records no such
/// attempt, see
/// [`RemoteResult::past_publish_close`](crate::remote_task::RemoteResult::past_publish_close).
/// The driver read the deadline in force. `finished` is the timeout that the
/// finalize wrote, or the outcome of the body that it kept. So a success
/// inside a deadline that a pause moved records no failed attempt, as on
/// Postgres. The metrics carry the build of the serving process, as each
/// other metric of the attempt does. The caller records after the finalize,
/// so a failed settle records nothing, and its retry records once. The
/// finalize marks the claim, so a later settle of the same result records
/// nothing, see [`record_taken_attempt`].
fn record_deferred_attempt(
    metrics: &dyn MetricsRecorder,
    task: &ClaimedTask,
    result: &crate::remote_task::RemoteResult,
    finished: Result<&Result<Value, String>, TimeoutType>,
) {
    if !result.past_publish_close {
        return;
    }
    let recorder = AttemptRecorder {
        metrics,
        build: &result.served_build,
        outcomes: None,
    };
    let elapsed = std::time::Duration::from_millis(result.elapsed_ms);
    match finished {
        Ok(outcome) => record_attempt(recorder, task, elapsed, outcome, false),
        Err(timeout) => record_timed_out_attempt(recorder, task, elapsed, timeout),
    }
}

/// Record the attempt of a remote result past the total deadline of its
/// publish once, after its finalize. Any other result records nothing here.
///
/// `opened` is `true` when the finalize took the claim. Its transaction then
/// marked the claim, so the driver records the finalize outcome, see
/// [`record_deferred_attempt`]. Else another path took the claim between
/// the fence and the finalize, see [`record_taken_attempt`].
fn settle_deferred_attempt(
    conn: &Connection,
    metrics: &dyn MetricsRecorder,
    (task, opened): (&ClaimedTask, bool),
    result: &crate::remote_task::RemoteResult,
    finished: Result<&Result<Value, String>, TimeoutType>,
) -> SqliteResult<()> {
    if opened {
        record_deferred_attempt(metrics, task, result, finished);
        Ok(())
    } else {
        record_taken_attempt(conn, metrics, result)
    }
}

/// Record the attempt of a remote result past the total deadline of its
/// publish whose claim another path took, on the recorder of the driver.
///
/// A cancel, a reset, an operator fail-now or a close of the run takes the
/// claim and records no attempt. The serving process read the deadline of
/// the publish as passed, so it recorded nothing either. The Postgres worker
/// records the outcome of the body when such a path takes its claim. So the
/// driver records the outcome of the body, with the build of the serving
/// process.
///
/// The market settles a result again when its delete fails. A durable mark
/// on the claim makes the attempt record once, see
/// [`take_unrecorded_attempt`](crate::remote_task::take_unrecorded_attempt).
/// A finalize and a market expiry set that mark when they take the claim,
/// so a late result of such a claim records nothing here.
fn record_taken_attempt(
    conn: &Connection,
    metrics: &dyn MetricsRecorder,
    result: &crate::remote_task::RemoteResult,
) -> SqliteResult<()> {
    if !result.past_publish_close {
        return Ok(());
    }
    let Some((name, queue)) = crate::remote_task::take_unrecorded_attempt(conn, &result.key())?
    else {
        return Ok(());
    };
    let recorder = AttemptRecorder {
        metrics,
        build: &result.served_build,
        outcomes: None,
    };
    let elapsed = std::time::Duration::from_millis(result.elapsed_ms);
    let failure = result.outcome.as_ref().err().map(|error| {
        let (error_type, non_retryable, _) = autumn_harvest::failure::parse_error_payload(error);
        (error_type, non_retryable)
    });
    emit_attempt_of(recorder, (&name, &queue), elapsed, failure.as_ref());
    Ok(())
}

/// Record the timed-out attempt of a started remote claim that the market
/// expired past its total deadline, on the recorder of the driver.
///
/// The Postgres timeout enforcer records such an attempt with no build. The
/// expiry marks the claim, so the settle of the late result records
/// nothing, see [`record_taken_attempt`]. Its serving process read the
/// deadline of the publish as passed, so it recorded nothing either, see
/// [`record_deferred_attempt`].
pub fn record_expired_attempt(
    metrics: &dyn MetricsRecorder,
    task: &ClaimedTask,
    elapsed: std::time::Duration,
) {
    let recorder = AttemptRecorder {
        metrics,
        build: "",
        outcomes: None,
    };
    record_timed_out_attempt(recorder, task, elapsed, TimeoutType::ScheduleToClose);
}

/// Record the timed-out attempt of a started remote claim whose claimant
/// died, on the recorder of the driver. Returns `false` when the task has
/// no timeout that the Postgres enforcer would fire.
///
/// No result of that claim comes. The Postgres timeout enforcer times out
/// such a task at its heartbeat or start-to-close deadline, and records the
/// attempt with no build. The market reclaims the claim first, so the
/// driver records it at the reclaim with the same timeout type. A heartbeat
/// timeout wins, because a heartbeat deadline comes first. A task with
/// neither timeout records nothing, as a Postgres orphan reclaim records
/// nothing. The reclaim marks the claim, so a late result of a claimant
/// that comes back records nothing more, see [`record_taken_attempt`].
pub fn record_reclaimed_attempt(
    metrics: &dyn MetricsRecorder,
    task: &ClaimedTask,
    elapsed: std::time::Duration,
) -> bool {
    let Some(timeout) = reclaimed_timeout(task) else {
        return false;
    };
    // The driver ran no body, so its outlier window counts nothing.
    let recorder = AttemptRecorder {
        metrics,
        build: "",
        outcomes: None,
    };
    record_timed_out_attempt(recorder, task, elapsed, timeout);
    true
}

/// Whether a reclaim of a started claim of the remote task `task` records
/// its attempt on the driver, see [`reclaimed_timeout`]. A serving process
/// whose claim a sweep returned then records nothing for its body.
#[must_use]
pub fn reclaim_records_attempt(task: &crate::remote_task::RemoteTask) -> bool {
    reclaimed_timeout(&task.to_claimed()).is_some()
}

/// The timeout that the Postgres enforcer fires on a started `task` whose
/// worker died, see [`record_reclaimed_attempt`].
#[must_use]
pub const fn reclaimed_timeout(task: &ClaimedTask) -> Option<TimeoutType> {
    if matches!(task.dispatch.heartbeat_timeout_ms, Some(ms) if ms > 0) {
        Some(TimeoutType::Heartbeat)
    } else if matches!(task.start_to_close_ms, Some(ms) if ms > 0) {
        Some(TimeoutType::StartToClose)
    } else {
        None
    }
}

/// Ask the breakers of the serving process before a remote body.
///
/// An open `Defer` breaker sends the task back with no attempt spent, and
/// counts the deferral. An open `FailFast` breaker fails the task and
/// counts a failed attempt, as Postgres counts each short circuit.
fn remote_gate<'s>(
    task: &crate::remote_task::RemoteTask,
    stored: &ClaimedTask,
    serve: &RemoteServe<'s>,
    claim_now: i64,
) -> Result<BreakerTicket<'s>, Box<crate::remote_task::RemoteResult>> {
    use crate::remote_task::RemoteResult;
    match breaker_gate(serve.breakers, stored, claim_now) {
        BreakerGate::Allow(ticket) => Ok(ticket),
        BreakerGate::Defer { run_at, .. } => {
            serve.metrics.record_circuit_deferred(&task.name);
            Err(Box::new(RemoteResult {
                short_circuit: true,
                deferred_until: Some(run_at),
                ..RemoteResult::without_body(task, serve.worker_id, Ok(Value::Null))
            }))
        }
        BreakerGate::Fail(error) => {
            let failed = Err(error);
            let recorder = AttemptRecorder {
                metrics: serve.metrics.as_ref(),
                build: serve.worker_build,
                outcomes: serve.task_outcomes,
            };
            record_attempt(recorder, stored, std::time::Duration::ZERO, &failed, true);
            Err(Box::new(RemoteResult {
                short_circuit: true,
                ..RemoteResult::without_body(task, serve.worker_id, failed)
            }))
        }
    }
}

/// The owner of a remote body: the run of `task` and the settings of the
/// serving process.
///
/// It holds no session cap, quota, cost hold or result store, because the
/// driver of the file applies each of them.
fn remote_owner<'a>(
    task: &'a crate::remote_task::RemoteTask,
    serve: &'a RemoteServe<'a>,
    context_headers: &'a HashMap<String, String>,
    (labels, defaults): (
        &'a HashMap<String, String>,
        &'a autumn_harvest::run_defaults::RunDefaultsCache,
    ),
) -> RunOwner<'a> {
    RunOwner {
        workflow_id: &task.workflow_id,
        workflow_type: &task.workflow_type,
        tenant: task.tenant.as_deref(),
        context_headers,
        state: serve.state,
        codecs: serve.codecs,
        sessions: session::SessionHost {
            worker_id: serve.worker_id,
            max_sessions: 0,
        },
        quota: None,
        labels,
        breakers: serve.breakers,
        write_ledger: serve.write_ledger,
        cost_hold: None,
        result_store: None,
        metrics: serve.metrics,
        activity_defaults: defaults,
        served_queues: None,
        worker_build: serve.worker_build,
        task_outcomes: serve.task_outcomes,
        shard_label: 0,
        fairness_key: None,
        progress: serve.progress.clone(),
    }
}

/// What the driver of a file brings to the apply of a remote result.
#[derive(Clone, Copy)]
pub struct RemoteApplyLocal<'a> {
    /// The recorder of the driver. A retry records on it.
    pub metrics: &'a dyn MetricsRecorder,
    /// The circuit breakers of the driver. An attempt past the total
    /// deadline of its publish counts here, see
    /// [`RemoteResult::past_publish_close`](crate::remote_task::RemoteResult::past_publish_close).
    pub breakers: &'a CircuitBreakerRegistry,
    /// The write ledger switch of the driver. `None` stores no entry.
    pub write_ledger: Option<&'a std::sync::Arc<autumn_harvest::write_ledger::WriteLedgerConfig>>,
}

/// The breaker of one remote activity in the driver of its file.
///
/// A serving process cannot see a workflow pause, so the driver counts
/// each failure that depends on the total deadline in force. The count
/// has no dispatch token, as the Postgres timeout enforcer counts a
/// timeout of a claim of another process.
pub struct DriverBreaker<'a> {
    /// The circuit breakers of the driver.
    pub breakers: &'a CircuitBreakerRegistry,
    /// The recorder of the driver. A transition records on it.
    pub metrics: &'a dyn MetricsRecorder,
    /// The name of the activity.
    pub name: &'a str,
}

impl DriverBreaker<'_> {
    /// Count one retryable failure, and record a trip.
    pub fn count_failure(&self) {
        let transition = self
            .breakers
            .on_external_failure(self.name, std::time::Instant::now());
        emit_circuit_transition(self.metrics, self.name, transition);
    }
}

/// Give back the rate token that the admission of the remote `task` took.
/// A task that no admission started took none.
pub fn refund_remote_token(conn: &Connection, task: &ClaimedTask, now: i64) -> SqliteResult<()> {
    if let Some(key) = &task.dispatch.rate_limit_key
        && crate::remote_task::started_at(conn, &task.task_id)?.is_some()
    {
        dispatch::refund_token(conn, key, now)?;
    }
    Ok(())
}

/// Apply the `Defer` short circuit of a remote attempt. The task waits in
/// its file until `until` and spends no attempt, as an inline short
/// circuit waits. The wait never passes the total deadline, and the start
/// budget starts again. The rate token of the start goes back. Returns the
/// run when the claim was current.
fn defer_remote(
    conn: &mut Connection,
    result: &crate::remote_task::RemoteResult,
    until: i64,
    now: i64,
) -> SqliteResult<Option<ExecutionId>> {
    let tx = conn.transaction()?;
    let Some((exec_id, task)) = crate::remote_task::fenced(&tx, &result.key())? else {
        return Ok(None);
    };
    refund_remote_token(&tx, &task, now)?;
    let run_at = task
        .schedule_to_close_at
        .filter(|at| *at > 0)
        .map_or(until, |at| until.min(at));
    crate::remote_task::withdraw(&tx, &task.task_id)?;
    queue::defer_task_to_new_start(
        &tx,
        &task.task_id,
        run_at,
        task.dispatch.restarted_start(run_at),
    )?;
    tx.commit()?;
    Ok(Some(exec_id))
}

/// Record the duration and the outcome of one attempt that returned.
///
/// The shared [`emit_activity_attempt`] records them, as for each Postgres
/// attempt. A failure also counts on `harvest.activity.failed`. Its
/// `non_retryable` label follows the Postgres rule for the same path.
/// A failure before the body follows the retry decision, as
/// `fail_attempt_before_handler` does. A body failure keeps the flag of its
/// payload, as `AttemptMetrics` does.
///
/// [`emit_activity_attempt`]: autumn_harvest::telemetry::emit_activity_attempt
fn record_attempt(
    recorder: AttemptRecorder<'_>,
    task: &ClaimedTask,
    elapsed: std::time::Duration,
    result: &Result<Value, String>,
    before_body: bool,
) {
    let failure = attempt_failure(task, result, before_body);
    emit_attempt(recorder, task, elapsed, failure.as_ref());
}

/// The error type and the non-retryable flag of the attempt `result` of
/// `task`, or `None` for a completion.
fn attempt_failure(
    task: &ClaimedTask,
    result: &Result<Value, String>,
    before_body: bool,
) -> Option<(String, bool)> {
    result.as_ref().err().map(|error| {
        let (error_type, typed, _) = autumn_harvest::failure::parse_error_payload(error);
        let non_retryable = if before_body {
            failure_is_non_retryable(task, error)
        } else {
            typed
        };
        (error_type, non_retryable)
    })
}

/// Record an attempt whose body ran past a timeout as a failed attempt.
///
/// The Postgres timeout enforcer records such an attempt with the error
/// type of its timeout text. A worker that later reports the attempt
/// records nothing.
fn record_timed_out_attempt(
    recorder: AttemptRecorder<'_>,
    task: &ClaimedTask,
    elapsed: std::time::Duration,
    timeout_type: TimeoutType,
) {
    let failure = timeout_failure(task, timeout_type);
    emit_attempt(recorder, task, elapsed, Some(&failure));
}

/// The error type and the non-retryable flag of an attempt of `task` that
/// ran past `timeout_type`.
fn timeout_failure(task: &ClaimedTask, timeout_type: TimeoutType) -> (String, bool) {
    let error = autumn_harvest::error::HarvestError::Timeout {
        timeout_type,
        task_name: task.name.clone(),
    }
    .to_string();
    let (error_type, non_retryable, _) = autumn_harvest::failure::parse_error_payload(&error);
    (error_type, non_retryable)
}

/// Where the metrics of one attempt go: the recorder and the build of the
/// process that runs the body.
///
/// The inline drain records on its own runtime. A serving process of the
/// task market records on its own recorder, as the Postgres worker that
/// runs a body does. The driver of the file records the retry, because its
/// finalize puts the task back. It also records an attempt past the total
/// deadline of the publish, with the build of the serving process, see
/// [`record_deferred_attempt`]. A market expiry of a started claim records
/// its timed-out attempt on the driver with no build, see
/// [`record_expired_attempt`]. A cancel, a reset, an operator fail-now or a
/// close of the run takes a claim and records nothing. The settle of the
/// late result then records the outcome of the body on the driver, with the
/// build of the serving process, see [`record_taken_attempt`].
///
/// The market can settle one result twice. So each path that records on the
/// driver marks the claim in the transaction that takes it, see
/// [`take_unrecorded_attempt`](crate::remote_task::take_unrecorded_attempt).
/// Each attempt then records once.
///
/// `outcomes` is the outlier window of the process that ran the body. The
/// inline drain and a serving process count each attempt there. A path
/// that records on the driver for a serving process counts nothing. So an
/// attempt counts only on the process that ran it, as on Postgres.
#[derive(Clone, Copy)]
struct AttemptRecorder<'a> {
    metrics: &'a dyn MetricsRecorder,
    build: &'a str,
    outcomes: Option<&'a autumn_harvest::worker_outlier::TaskOutcomeWindow>,
}

impl RunOwner<'_> {
    /// The recorder of the attempts of this drain.
    fn recorder(&self) -> AttemptRecorder<'_> {
        AttemptRecorder {
            metrics: self.metrics.as_ref(),
            build: self.worker_build,
            outcomes: self.task_outcomes,
        }
    }
}

/// Record one attempt of `task` on `recorder`, with its build label and the
/// queue of the task.
fn emit_attempt(
    recorder: AttemptRecorder<'_>,
    task: &ClaimedTask,
    elapsed: std::time::Duration,
    failure: Option<&(String, bool)>,
) {
    emit_attempt_of(recorder, (&task.name, &task.queue), elapsed, failure);
}

/// Record one attempt of the activity `name` on `queue`, on `recorder`,
/// with its build label.
fn emit_attempt_of(
    recorder: AttemptRecorder<'_>,
    (name, queue): (&str, &str),
    elapsed: std::time::Duration,
    failure: Option<&(String, bool)>,
) {
    use autumn_harvest::telemetry::ActivityStatus;
    let status = if failure.is_some() {
        ActivityStatus::Failed
    } else {
        ActivityStatus::Completed
    };
    if let Some(window) = recorder.outcomes {
        window.record(failure.is_some(), elapsed);
    }
    let build = autumn_harvest::telemetry::build_id_label(recorder.build);
    autumn_harvest::telemetry::emit_activity_attempt(
        recorder.metrics,
        name,
        queue,
        build.as_ref(),
        elapsed.as_secs_f64(),
        status,
        failure.map(|(error_type, non_retryable)| (error_type.as_str(), *non_retryable)),
    );
}

/// How the commit of a claim reaches the disk.
///
/// The claim of a frozen task writes one value: `state = 'RUNNING'` on its
/// row. Each open returns a `RUNNING` row to `PENDING`
/// ([`reclaim_orphaned_running`](crate::queue::reclaim_orphaned_running)). So
/// the file after a reopen is the same with that commit or without it, and a
/// sync of that commit buys nothing.
///
/// `Deferred` is correct only in WAL mode. There, a commit that is not synced
/// survives a crash of the process. A power loss can drop it, and then the
/// file returns to the commit before it, where the row is `PENDING`. The WAL
/// is one sequence, so the next synced commit also syncs the claim. A
/// heartbeat or a result is thus never durable without its claim.
///
/// The `ActivityStarted` of a deferred claim is not synced either. It is
/// later in the WAL than the claim, so it is never durable without the
/// claim. The synced finalize of the attempt makes both durable.
///
/// A claim that also freezes the defaults of a late-registered task stays
/// synced (issue #1068). A lost freeze would let a changed registration set
/// the contract of a task whose body already ran.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClaimSync {
    /// Sync each claim commit, as each other commit.
    Full,
    /// Leave a claim that only sets `RUNNING` to the next synced commit.
    Deferred,
}

/// The result of one claim transaction.
enum Claimed<'a> {
    /// No task is ready.
    Idle,
    /// The task is `RUNNING`, and its defaults are frozen. A reserved session
    /// task has no spec.
    Task(Box<ClaimedTask>, Option<&'a ActivitySpec>),
    /// The next task needs a freeze, so its claim must be synced. The
    /// transaction rolled back.
    NeedsSync,
}

/// The attempt cap of a claimed task, at least 1.
///
/// The task is always frozen here. The freeze-or-read step of the claim sets
/// `defaults_frozen` and `max_attempts`. A row frozen at schedule time
/// already has them. So a frozen task never falls back to `spec.max_attempts`
/// (#1068). The mutable registry would defeat the freeze if a frozen row held
/// NULL. The spec fallback is a defensive read for the unreachable unfrozen
/// case. Clamp to `>= 1` as `ActivitySpec::new` does: a body runs once.
fn resolved_max_attempts(task: &ClaimedTask, spec: &ActivitySpec) -> u32 {
    debug_assert!(
        task.max_attempts.is_some(),
        "a frozen task must carry a resolved max_attempts (issue #1068 freeze invariant)",
    );
    if task.defaults_frozen {
        task.max_attempts.unwrap_or(1).max(1)
    } else {
        task.max_attempts.unwrap_or(spec.max_attempts).max(1)
    }
}

/// The deadline that a claimed task passed before its body runs, if any.
///
/// The start deadline comes first, as in the Postgres timeout scan. A task
/// that no worker started in its start budget times out with
/// `ScheduleToStart`, once. A
/// session acquire has no spec, so `session::acquire` checks its start
/// bound before this check runs.
///
/// An operator hold suspends the start budget, as the Postgres scan skips a
/// held row. So a `held` task times out only with `ScheduleToClose`. The
/// publish of a remote task reads this rule, as the inline claim does.
pub fn passed_bound(task: &ClaimedTask, claim_now: i64) -> Option<TimeoutType> {
    if !task.held && schedule_to_close_exceeded(claim_now, task.schedule_to_start_at) {
        return Some(TimeoutType::ScheduleToStart);
    }
    schedule_to_close_exceeded(claim_now, task.schedule_to_close_at)
        .then_some(TimeoutType::ScheduleToClose)
}

/// Meet a claimed task with its session before anything runs.
///
/// The acquire, the release and the drop release have no body, so the
/// session module runs them. A member runs only on a live session of this
/// worker. Else the gate fails it with `SessionBroken`. A task with no
/// session reads no clock here, so the clock reads of a body stay as they
/// were.
///
/// A held task comes first. The claim takes it only at its close deadline,
/// so it times out with `ScheduleToClose` here. Its start budget does not
/// apply while it is held, as on Postgres, so no session step may read it.
fn session_gate(
    conn: &mut Connection,
    exec_id: ExecutionId,
    task: &ClaimedTask,
    spec: Option<&ActivitySpec>,
    owner: &RunOwner<'_>,
    failure_now: &(dyn Fn() -> i64 + Send + Sync),
) -> SqliteResult<session::Gate> {
    if task.held {
        finalize_activity_timeout(conn, exec_id, task, TimeoutType::ScheduleToClose)?;
        return Ok(session::Gate::Settled(true));
    }
    match spec {
        None => session::run_reserved(
            conn,
            exec_id,
            task,
            owner.sessions,
            owner.codecs,
            failure_now(),
        )
        .map(session::Gate::Settled),
        Some(_) if task.session_id.is_none() => Ok(session::Gate::Admit),
        Some(_) => session::admit_member(conn, exec_id, task, owner.sessions, failure_now()),
    }
}

/// Claim the next ready task of `exec_id` and freeze its defaults.
///
/// Under [`ClaimSync::Deferred`] the first claim runs with no commit sync and
/// takes only a frozen task. An unfrozen task rolls that claim back, and a
/// synced claim takes it.
///
/// `now` is the start of the cycle. It selects the due tasks, so an
/// immediate retry is due in the same pass. `claim_now` is the clock at the
/// claim. The gates read it, so a token and a deadline use the real time.
///
/// The returned [`ClaimSync`] tells how the claim commit reached the disk.
/// The start of the attempt uses the same level. See [`record_start`].
#[allow(clippy::too_many_arguments)]
fn claim_ready<'a>(
    conn: &mut Connection,
    exec_id: ExecutionId,
    now: i64,
    claim_now: i64,
    activities: &'a HashMap<String, ActivitySpec>,
    owner: &RunOwner<'_>,
    claim_sync: ClaimSync,
) -> SqliteResult<Option<(ClaimedTask, Option<&'a ActivitySpec>, ClaimSync)>> {
    // A cost hold reads its signal once per claim, as on Postgres.
    let scan = ClaimScan {
        exec_id,
        now,
        claim_now,
        activities,
        labels: owner.labels,
        breakers: owner.breakers,
        held: owner.cost_hold.filter(|hold| hold.holds()),
        overrides: owner.activity_defaults,
        served: owner.served_queues,
        build: owner.worker_build,
    };
    // The tasks that a committed claim moved to their next rate token.
    let mut deferred = Vec::new();
    if claim_sync == ClaimSync::Deferred {
        let mut relaxed = RelaxedSync::begin(conn)?;
        let claimed = claim_in_tx(relaxed.conn, &scan, true, &mut deferred);
        // Restore the sync level first, so an error below cannot skip it.
        relaxed.restore()?;
        match claimed? {
            Claimed::Idle => {
                record_rate_deferrals(owner, &deferred);
                return Ok(None);
            }
            Claimed::Task(task, spec) => {
                record_rate_deferrals(owner, &deferred);
                return Ok(Some((*task, spec, ClaimSync::Deferred)));
            }
            Claimed::NeedsSync => {}
        }
    }
    let claimed = claim_in_tx(conn, &scan, false, &mut deferred)?;
    record_rate_deferrals(owner, &deferred);
    match claimed {
        Claimed::Task(task, spec) => Ok(Some((*task, spec, ClaimSync::Full))),
        Claimed::Idle | Claimed::NeedsSync => Ok(None),
    }
}

/// Record `harvest.rate_limit.throttled` once for each task in `deferred`,
/// after the commit of its claim.
///
/// The Postgres worker records it each time that a task waits for a rate
/// token. The label is the activity name, never the bucket key. A dynamic
/// key holds caller input, so it has no bound on its cardinality.
fn record_rate_deferrals(owner: &RunOwner<'_>, deferred: &[String]) {
    for activity in deferred {
        owner.metrics.record_rate_limit_throttled(activity);
    }
}

/// The inputs of one claim scan.
struct ClaimScan<'a, 'b> {
    exec_id: ExecutionId,
    /// The start of the cycle. A task due at it is ready.
    now: i64,
    /// The clock at the claim. The gates read it.
    claim_now: i64,
    activities: &'a HashMap<String, ActivitySpec>,
    labels: &'b HashMap<String, String>,
    /// The breakers of this worker. A task with a breaker takes its token
    /// at the breaker admission.
    breakers: &'b CircuitBreakerRegistry,
    /// The cost hold of this worker while its signal is high, else `None`.
    held: Option<&'b autumn_harvest::cost_hold::CostHold>,
    /// The run-default cache. A freeze applies its activity override.
    overrides: &'b autumn_harvest::run_defaults::RunDefaultsCache,
    /// The served queue list as a JSON array. `None` serves each queue.
    served: Option<&'b str>,
    /// The build id of the worker.
    build: &'b str,
}

/// One claim transaction: the `RUNNING` flip and the freeze commit together.
///
/// The scan reads the ready tasks of the run in `seq` order. It freezes the
/// defaults of each one, then gates it with [`dispatch::gate`]. It takes the
/// first task that passes. A parked or deferred task keeps its write, and a
/// skipped task stays ready. See [`dispatch`](crate::dispatch).
///
/// `frozen_only` rolls back the claim at an unfrozen task, and at a task with
/// a rate limit, and returns [`Claimed::NeedsSync`]. A token taken in a lost
/// claim commit would come back after a power loss. So that claim is synced,
/// as a freeze is.
///
/// `deferred` gets the name of each task that the gate moves to its next
/// rate token. A claim that rolls back keeps no move, so the call clears it
/// first.
fn claim_in_tx<'a>(
    conn: &mut Connection,
    scan: &ClaimScan<'a, '_>,
    frozen_only: bool,
    deferred: &mut Vec<String>,
) -> SqliteResult<Claimed<'a>> {
    deferred.clear();
    let tx = queue::begin_claim(conn)?;
    let mut after_seq = -1;
    loop {
        let Some((seq, mut task)) = queue::next_ready_task(
            &tx,
            scan.exec_id,
            scan.now,
            after_seq,
            scan.served,
            scan.build,
        )?
        else {
            tx.commit()?;
            return Ok(Claimed::Idle);
        };
        after_seq = seq;
        // A reserved session task has no body and no spec. The schedule froze
        // its one attempt.
        if autumn_harvest::is_reserved_session_activity_name(&task.name) {
            queue::mark_running(&tx, &task.task_id)?;
            tx.commit()?;
            return Ok(Claimed::Task(Box::new(task), None));
        }
        // With no registered body, drop the transaction to roll back the claim.
        // The row stays `PENDING` and a later registration in the SAME runtime
        // can claim it, with no DB reopen. The error still surfaces from the
        // drive loop, as the non-determinism gate does.
        let Some(spec) = crate::runtime::activity_spec(scan.activities, &task.name) else {
            drop(tx);
            return Err(crate::error::SqliteError::unregistered(&task.name));
        };
        if frozen_only && !task.defaults_frozen {
            drop(tx);
            return Ok(Claimed::NeedsSync);
        }
        // Freeze or read the resolved defaults (issue #1068) in this same
        // transaction. See [`freeze_defaults_at_claim`].
        freeze_defaults_at_claim(
            &tx,
            scan.exec_id,
            &mut task,
            spec,
            scan.overrides,
            scan.activities,
        )?;
        if frozen_only && task.dispatch.rate_limit_key.is_some() {
            drop(tx);
            return Ok(Claimed::NeedsSync);
        }
        task.dispatch = task.dispatch.with_result_cap_of(Some(&spec.dispatch));
        let gates = dispatch::Gates {
            labels: scan.labels,
            rate: spec.dispatch.rate_limit.as_ref(),
            take_token: !scan.breakers.has_policy(&task.name),
            cost_held: dispatch::cost_holds(scan.held, &task.name),
        };
        match dispatch::gate(&tx, &task, &gates, scan.claim_now)? {
            dispatch::Verdict::Take => {
                queue::mark_running(&tx, &task.task_id)?;
                tx.commit()?;
                return Ok(Claimed::Task(Box::new(task), Some(spec)));
            }
            dispatch::Verdict::Park => queue::park_task(&tx, &task.task_id)?,
            dispatch::Verdict::Skip => {}
            dispatch::Verdict::Defer(run_at) => {
                queue::postpone_task(&tx, &task.task_id, run_at)?;
                deferred.push(task.name.clone());
            }
        }
    }
}

/// A connection whose commits are not synced until [`restore`](Self::restore).
///
/// `PRAGMA synchronous` takes effect when it compiles, so each change is a
/// new statement and never a cached one.
struct RelaxedSync<'c> {
    conn: &'c mut Connection,
    restored: bool,
}

impl<'c> RelaxedSync<'c> {
    fn begin(conn: &'c mut Connection) -> SqliteResult<Self> {
        conn.execute_batch("PRAGMA synchronous = NORMAL")?;
        Ok(Self {
            conn,
            restored: false,
        })
    }

    /// Sync each later commit again.
    fn restore(&mut self) -> SqliteResult<()> {
        self.conn.execute_batch("PRAGMA synchronous = FULL")?;
        self.restored = true;
        Ok(())
    }
}

impl Drop for RelaxedSync<'_> {
    /// An unwind or a failed [`restore`](Self::restore) must not leave later
    /// commits without a sync.
    fn drop(&mut self) {
        if !self.restored
            && let Err(error) = self.conn.execute_batch("PRAGMA synchronous = FULL")
        {
            tracing::error!(%error, "the commit sync level was not restored after a claim");
        }
    }
}

/// The run that owns a drain (issue #2024). `ActivityContext::info()` reports it.
pub struct RunOwner<'a> {
    /// The run's business `workflow_id`.
    pub workflow_id: &'a str,
    /// The run's workflow type, the `#[workflow]` fn name.
    pub workflow_type: &'a str,
    /// The verified tenant of the run (issue #1977). `ActivityContext::run_tenant`
    /// reads it. `None` = no tenant.
    pub tenant: Option<&'a str>,
    /// The ambient context headers of the run. `ActivityContext::header`
    /// reads them in each activity and local activity, as on Postgres.
    pub context_headers: &'a HashMap<String, String>,
    /// The app state that `ctx.state::<T>()` reads (issue #2467).
    pub state: &'a SharedState,
    /// The codecs of the runtime. The drain decodes the stored input and
    /// checkpoint of each claimed task with them before the body runs.
    pub codecs: &'a autumn_harvest::payload_codec::PayloadCodecs,
    /// The worker that hosts the sessions of the run.
    pub sessions: crate::session::SessionHost<'a>,
    /// The quota of the workflow type. Its LLM caps bound each activity
    /// attempt of the run.
    pub quota: Option<autumn_harvest::quota::QuotaPolicy>,
    /// The capability labels of this worker. A claim parks a task whose
    /// `requires` they do not meet.
    pub labels: &'a HashMap<String, String>,
    /// The circuit breakers of this worker.
    pub breakers: &'a CircuitBreakerRegistry,
    /// The write ledger switch of the runtime (issue #3073). `None` keeps
    /// the ledger off.
    pub write_ledger: Option<&'a std::sync::Arc<autumn_harvest::write_ledger::WriteLedgerConfig>>,
    /// The cost hold of this worker (autumn#1720). A claim skips a task of a
    /// held type while its signal is high.
    pub cost_hold: Option<&'a autumn_harvest::cost_hold::CostHold>,
    /// The payload store of the fan-out result writer. `None` has no store.
    pub result_store: Option<ResultStore<'a>>,
    /// The recorder of the catalogue metrics. Each attempt records its
    /// duration and its outcome on it. The context of each attempt gets it
    /// too, as on Postgres. So `ctx.metrics()` and an LLM budget refusal
    /// record on it.
    pub metrics: &'a std::sync::Arc<dyn autumn_harvest::telemetry::MetricsRecorder>,
    /// The run-default cache of the runtime. A late registration freezes
    /// the activity override of its map at the first claim.
    pub activity_defaults: &'a autumn_harvest::run_defaults::RunDefaultsCache,
    /// The served queue list as a JSON array. A claim takes only the tasks
    /// of these queues and the session tasks. `None` serves each queue.
    pub served_queues: Option<&'a str>,
    /// The build id of the worker. A claim takes only the tasks of a run
    /// that this build may run. See [`build_routing`](crate::build_routing).
    pub worker_build: &'a str,
    /// The outlier window of the process. Each attempt that this drain runs
    /// counts in it. `None` counts nothing.
    pub task_outcomes: Option<&'a autumn_harvest::worker_outlier::TaskOutcomeWindow>,
    /// The label of the slot of the file on the dispatch metric. Each claim
    /// counts once on it, as each Postgres dispatch counts on its shard. An
    /// unclaimed file counts on 0, the label of the Postgres default shard.
    pub shard_label: u16,
    /// The fairness key of the run. A claim of the task market shares its
    /// slots by the key. So no cycle starts a task of such a run at once.
    pub fairness_key: Option<&'a str>,
    /// Where the live chunks of each activity attempt go. `None` drops
    /// them. A local body with a context sends its chunks here too, as on
    /// Postgres.
    pub progress:
        Option<std::sync::Arc<dyn autumn_harvest::activity_progress::ActivityProgressSink>>,
}

/// Decode the stored input and checkpoint of `task`, as the Postgres worker
/// does after its claim (issue #2043).
///
/// The row stores the column form, and the body gets the plain values. A
/// cell that does not decode returns the task as stored, with the failure
/// of the attempt. The body then never runs. The retry policy applies to
/// the failure, and an operator can restore the key.
fn decode_claimed(
    codecs: &autumn_harvest::payload_codec::PayloadCodecs,
    task: ClaimedTask,
) -> (ClaimedTask, Option<String>) {
    let decoded = codecs.decode_column(&task.input).and_then(|input| {
        let checkpoint = codecs.decode_column_opt(task.heartbeat_details.as_ref())?;
        Ok((input, checkpoint))
    });
    match decoded {
        Ok((input, heartbeat_details)) => (
            ClaimedTask {
                input,
                heartbeat_details,
                ..task
            },
            None,
        ),
        Err(error) => {
            tracing::warn!(
                task_id = %task.task_id,
                error_kind = autumn_harvest::codec_rotation::sweep_error_kind(&error),
                "activity payload could not be decoded"
            );
            (task, Some(payload_decode_failure()))
        }
    }
}

/// The retryable failure of an attempt whose stored payload does not
/// decode, before any body runs.
fn payload_decode_failure() -> String {
    use autumn_harvest::failure::IntoActivityErrorString as _;
    autumn_harvest::failure::ActivityFailure::retryable(
        autumn_harvest::failure::ERROR_TYPE_PAYLOAD_DECODE_FAILED,
        "the stored activity input or checkpoint could not be decoded",
    )
    .into_error_payload()
}

/// A claimed task whose stored payload does not decode, before any body
/// runs.
pub struct UndecodableTask<'a> {
    /// The run of the task.
    pub exec_id: ExecutionId,
    /// The claimed task.
    pub task: &'a ClaimedTask,
    /// The resolved retry cap.
    pub max_attempts: u32,
    /// The worker id that the start event names.
    pub worker_id: &'a str,
}

impl UndecodableTask<'_> {
    /// Start and fail the attempt in the transaction `tx` at `now`, with a
    /// retryable `PayloadDecodeFailed`.
    ///
    /// The remote publish calls it for a task whose run headers do not
    /// decode, as the Postgres worker fails such a task. The retry policy
    /// then applies, and an operator can restore the key. The body never
    /// runs.
    ///
    /// # Errors
    ///
    /// Returns a persistence error. The caller then rolls back.
    pub fn fail_within_tx(
        &self,
        tx: &Connection,
        error: &autumn_harvest::error::HarvestError,
        now: i64,
    ) -> SqliteResult<()> {
        use autumn_harvest::failure::IntoActivityErrorString as _;
        tracing::warn!(
            task_id = %self.task.task_id,
            error_kind = autumn_harvest::codec_rotation::sweep_error_kind(error),
            "the context headers of a remote task could not be decoded"
        );
        let failure = autumn_harvest::failure::ActivityFailure::retryable(
            autumn_harvest::failure::ERROR_TYPE_PAYLOAD_DECODE_FAILED,
            "the stored activity input, checkpoint or headers could not be decoded",
        )
        .into_error_payload();
        queue::mark_running(tx, &self.task.task_id)?;
        append_start(tx, self.exec_id, self.task, self.worker_id)?;
        finalize_within_tx(
            tx,
            self.exec_id,
            self.task,
            self.max_attempts,
            now,
            now,
            Err(failure),
            &[],
        )?;
        Ok(())
    }
}

/// The payload store and the codecs of the fan-out result writer.
#[derive(Clone, Copy)]
pub struct ResultStore<'a> {
    /// The store, behind its offloader.
    pub offloader: &'a autumn_harvest::payload_store::PayloadOffloader,
    /// The codecs that encode a blob, as the history encodes an event.
    pub codecs: &'a autumn_harvest::payload_codec::PayloadCodecs,
}

/// The heartbeat channel capacity. The drain empties it on every poll, so a
/// small bound is enough.
const HEARTBEAT_CHANNEL_CAPACITY: usize = 16;

/// The heartbeats of one attempt, each with its send time.
type Heartbeats = mpsc::Receiver<StampedHeartbeat>;

/// Build the `ActivityContext` for one attempt of `task` (issue #2024).
///
/// The values match the Postgres worker for one process. `attempt` is 1-based.
/// `previous_failure` is set on a retry only. The returned receiver gets every
/// heartbeat of the attempt.
///
/// `earlier_starts` is `task.attempt + task.reclaims` (issue #3016). Each
/// consumed attempt ran the body. Each reclaim followed a claim whose body may
/// have run, and it consumed no attempt.
fn activity_context(
    exec_id: ExecutionId,
    owner: &RunOwner<'_>,
    task: &ClaimedTask,
    claim_now: i64,
    max_attempts: u32,
) -> (ActivityContext, Heartbeats) {
    let (tx, rx) = mpsc::channel(HEARTBEAT_CHANNEL_CAPACITY);
    let identity = ActivityIdentity::new(
        exec_id,
        owner.workflow_id,
        owner.workflow_type,
        task.name.clone(),
        task.activity_id,
    );
    let attempt = task.attempt.saturating_add(1);
    let task_id = task.task_id.parse().ok();
    debug_assert!(task_id.is_some(), "a task row id is a UUID");
    let ctx = ActivityContext::new_embedded(
        owner.state.clone(),
        identity,
        tx,
        task.heartbeat_details.clone(),
    )
    .with_embedded_run_tenant(owner.tenant.map(str::to_owned))
    .with_context_headers(std::sync::Arc::new(owner.context_headers.clone()))
    .with_queue_name(task.queue.clone())
    .with_task_id(task_id)
    .with_deadline(attempt_deadline(
        claim_now,
        task.start_to_close_ms,
        task.schedule_to_close_at,
    ))
    .with_attempt(attempt)
    .with_earlier_starts(task.attempt.saturating_add(task.reclaims))
    .with_max_attempts(max_attempts)
    .with_write_ledger(owner.write_ledger.cloned())
    .with_metrics(std::sync::Arc::clone(owner.metrics))
    .with_previous_failure(if attempt > 1 {
        task.last_error.clone()
    } else {
        None
    });
    let ctx = match &owner.progress {
        Some(sink) => ctx.with_progress_sink(std::sync::Arc::clone(sink)),
        None => ctx,
    };
    // The timeout lets the body start an auto heartbeat, as on Postgres.
    let ctx = match task.dispatch.heartbeat_timeout() {
        Some(timeout) => ctx.with_heartbeat_timeout(timeout),
        None => ctx,
    };
    (ctx, rx)
}

/// Add the LLM budget of the run to the context of one attempt.
///
/// The spend is read once, at claim. A local activity is not checked, as on
/// Postgres.
fn with_llm_budget(
    conn: &Connection,
    exec_id: ExecutionId,
    owner: &RunOwner<'_>,
    (ctx, rx): (ActivityContext, Heartbeats),
    claim_now: i64,
) -> crate::error::SqliteResult<(ActivityContext, Heartbeats)> {
    let budget = crate::runtime::llm_budget(conn, exec_id, owner.quota.as_ref(), claim_now)?;
    Ok(match budget {
        Some(snapshot) => (ctx.with_llm_budget(snapshot), rx),
        None => (ctx, rx),
    })
}

/// The attempt deadline: the earlier of `claim_ms + start_to_close_ms` and
/// `schedule_to_close_at` (issue #2024).
///
/// It is the same rule as the Postgres worker. A non-positive budget is
/// unbounded, as in [`start_to_close_exceeded`]. `claim_ms` can be a simulated
/// clock, but `ActivityContext::time_remaining` reads the real clock. So the
/// result is the remaining span added to `Timestamp::now()`.
fn attempt_deadline(
    claim_ms: i64,
    start_to_close_ms: Option<i64>,
    schedule_to_close_at: Option<i64>,
) -> Option<Timestamp> {
    let per_attempt = start_to_close_ms
        .filter(|ms| *ms > 0)
        .map(|ms| claim_ms.saturating_add(ms));
    let at = match (per_attempt, schedule_to_close_at) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (Some(only), None) | (None, Some(only)) => Some(only),
        (None, None) => None,
    }?;
    let remaining = jiff::SignedDuration::from_millis(at.saturating_sub(claim_ms));
    Timestamp::now().checked_add(remaining).ok()
}

/// The outcome of one awaited activity body.
struct HandlerRun {
    /// The result of the body. A silent attempt has none, so the drain does
    /// not read this value then.
    result: Result<Value, String>,
    /// The LLM calls that the body recorded on its context.
    llm_calls: Vec<LlmCall>,
    /// The write ledger entries that the body staged (issue #3073).
    staged_writes: Option<StagedWrites>,
    /// True when the attempt sent no heartbeat within its heartbeat timeout.
    silent: bool,
}

/// Await one `#[activity]` handler with its context (issue #2024).
///
/// One `poll_fn` drives the body and the heartbeat channel. Each poll runs the
/// body under `catch_unwind`, then persists the latest heartbeat. So the last
/// heartbeat before a return is on the row before the finalize. A panic, in
/// the handler call or in a poll, becomes the typed `HandlerPanic` envelope,
/// as for a closure body.
///
/// A task with a heartbeat timeout also runs a [`Watchdog`]. Each heartbeat
/// moves it. When it fires, the drive drops the body, and the attempt is
/// silent. A body that returns after a silent span is silent too. Postgres
/// times out such an attempt while it runs, and refuses its late result.
///
/// Each heartbeat carries its send time. A body that blocks in a poll delivers
/// its heartbeats late. The watchdog and the silent check use the send times,
/// so the late drain does not hide a silent span. A silent span drops a
/// pending body at once.
///
/// It also returns the LLM calls that the body recorded on its context
/// (issue #2275). The finalize writes them only for a completion.
async fn run_handler(
    sink: &mut HeartbeatSink<'_>,
    handler: &ContextFn,
    (ctx, mut heartbeats): (ActivityContext, Heartbeats),
    task: &ClaimedTask,
) -> HandlerRun {
    let panicked = |payload| {
        Err(handler_panic_activity_envelope(
            autumn_harvest::error::panic_message(payload),
        ))
    };
    let call = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        handler(&ctx, task.input.clone())
    }));
    let mut body = match call {
        Ok(body) => body,
        Err(payload) => {
            return HandlerRun {
                result: panicked(payload),
                llm_calls: Vec::new(),
                staged_writes: None,
                silent: false,
            };
        }
    };
    let timeout = task.dispatch.heartbeat_timeout();
    let mut watchdog = timeout.and_then(Watchdog::arm);
    let mut last_beat = std::time::Instant::now();
    let mut gap = false;
    let (beat, gapped) = (&mut last_beat, &mut gap);
    let mut unsaved = None;
    let mut retry = None;
    // `move` takes the `&mut` sink itself. A shared capture needs the sink
    // to be `Sync`, so the drive future would not be `Send`.
    let result = std::future::poll_fn(move |cx| {
        let polled =
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| body.as_mut().poll(cx)));
        let wake = timeout.is_some().then_some(&mut *cx);
        let sent = persist_heartbeats(sink, &mut unsaved, &task.task_id, &mut heartbeats, wake);
        schedule_checkpoint_retry(&mut retry, unsaved.is_some(), cx);
        if let Some(timeout) = timeout
            && !sent.is_empty()
        {
            *gapped |= silent_between(*beat, &sent, timeout);
            *beat = sent.iter().copied().fold(*beat, std::time::Instant::max);
            if let Some(dog) = watchdog.as_mut() {
                dog.reset_from(*beat, timeout);
            }
        }
        match polled {
            Ok(Poll::Ready(result)) => Poll::Ready(Some(result)),
            Err(payload) => Poll::Ready(Some(panicked(payload))),
            Ok(Poll::Pending) => {
                // A silent span ends the attempt at once. A later heartbeat
                // does not keep it alive.
                if *gapped || watchdog.as_mut().is_some_and(|dog| dog.fired(cx)) {
                    Poll::Ready(None)
                } else {
                    Poll::Pending
                }
            }
        }
    })
    .await;
    let silent =
        result.is_none() || gap || timeout.is_some_and(|timeout| last_beat.elapsed() > timeout);
    HandlerRun {
        result: result
            .unwrap_or_else(|| Err(attempt_timeout_error(&TimeoutType::Heartbeat, &task.name))),
        llm_calls: ctx.llm_calls(),
        staged_writes: ctx.take_staged_writes(),
        silent,
    }
}

/// A timer of the drive of an attempt. It fires when an attempt sends no
/// heartbeat in its timeout. [`schedule_checkpoint_retry`] also uses it to
/// try an unsaved checkpoint again.
///
/// It needs a Tokio runtime with a timer. With none, [`Watchdog::arm`]
/// returns `None`, and the drain checks the timeout when the body returns.
struct Watchdog(std::pin::Pin<Box<tokio::time::Sleep>>);

impl Watchdog {
    /// Start the timer, or return `None` with no Tokio timer.
    fn arm(timeout: std::time::Duration) -> Option<Self> {
        tokio::runtime::Handle::try_current().ok()?;
        std::panic::catch_unwind(|| tokio::time::sleep(timeout))
            .ok()
            .map(|sleep| Self(Box::pin(sleep)))
    }

    /// Start the timeout again from `from`, the send time of a heartbeat.
    fn reset_from(&mut self, from: std::time::Instant, timeout: std::time::Duration) {
        if let Some(at) = tokio::time::Instant::from_std(from).checked_add(timeout) {
            self.0.as_mut().reset(at);
        }
    }

    /// True once the timeout ends. A `false` registers the waker.
    fn fired(&mut self, cx: &mut std::task::Context<'_>) -> bool {
        self.0.as_mut().poll(cx).is_ready()
    }
}

/// Wake the drive of an attempt when its unsaved checkpoint is due for a
/// new try.
///
/// The Postgres flusher tries a kept checkpoint again on each tick of
/// [`FLUSH_INTERVAL`](autumn_harvest::heartbeat::FLUSH_INTERVAL), whatever
/// the body does. Here the drive writes the checkpoint, and the drive runs
/// only when something wakes it. A body that waits on a long call would
/// thus hold the checkpoint back. So a timer of the same interval wakes the
/// drive while a checkpoint waits. A write removes the timer.
///
/// With no Tokio timer, no retry is armed, and the next poll of the body
/// tries the checkpoint again.
fn schedule_checkpoint_retry(
    retry: &mut Option<Watchdog>,
    pending: bool,
    cx: &mut std::task::Context<'_>,
) {
    let interval = autumn_harvest::heartbeat::FLUSH_INTERVAL;
    if !pending {
        *retry = None;
        return;
    }
    let timer = match retry {
        Some(timer) => timer,
        None => match Watchdog::arm(interval) {
            Some(timer) => retry.insert(timer),
            None => return,
        },
    };
    if timer.fired(cx) {
        timer.reset_from(std::time::Instant::now(), interval);
        timer.fired(cx);
    }
}

/// The stored error of a timed-out attempt. It matches the Postgres message
/// (`HarvestError::Timeout`), so `previous_failure` and a
/// `non_retryable_errors` match agree.
fn attempt_timeout_error(timeout_type: &TimeoutType, activity_name: &str) -> String {
    format!("timeout: {timeout_type} for {activity_name}")
}

/// What the breaker of an activity lets a claimed task do.
enum BreakerAdmit<'a> {
    /// Run the body. Report its outcome on the ticket.
    Run(BreakerTicket<'a>),
    /// A `Defer` breaker put the task back. It spent no attempt.
    Deferred,
    /// A `FailFast` breaker failed the task with `CircuitOpen`.
    Failed,
    /// The claim is no longer current, so no body runs. An operator fail-now
    /// took the task and recorded its terminal event.
    Lost,
}

/// The dispatch token of one attempt that a breaker tracks.
///
/// [`finish`](Self::finish) reports the outcome. A drop with no outcome
/// reports a cancel. So an attempt that leaves the drain on an error, or a
/// dropped drive, does not keep a half-open probe slot.
struct BreakerTicket<'a> {
    breakers: &'a CircuitBreakerRegistry,
    name: String,
    token: Option<DispatchToken>,
}

impl<'a> BreakerTicket<'a> {
    /// The ticket of an activity with no breaker. It reports nothing.
    const fn untracked(breakers: &'a CircuitBreakerRegistry) -> Self {
        Self {
            breakers,
            name: String::new(),
            token: None,
        }
    }

    /// Report the outcome of the attempt, and record the transition of the
    /// breaker through the shared rule, as the Postgres worker records it.
    fn finish_and_record(mut self, outcome: AttemptOutcome, metrics: &dyn MetricsRecorder) {
        let transition = self.report(outcome);
        emit_circuit_transition(metrics, &self.name, transition);
    }

    /// Report the outcome once. A later report finds no token.
    fn report(&mut self, outcome: AttemptOutcome) -> Option<CircuitTransition> {
        let token = self.token.take()?;
        self.breakers
            .on_result(&self.name, outcome, token, std::time::Instant::now())
    }

    /// Report that the call did not reach the downstream. A later
    /// [`finish`](Self::finish) then reports nothing.
    fn cancel(&mut self) {
        if let Some(token) = self.token.take() {
            self.breakers
                .on_cancelled(&self.name, token, std::time::Instant::now());
        }
    }
}

impl Drop for BreakerTicket<'_> {
    fn drop(&mut self) {
        if let Some(token) = self.token.take() {
            self.breakers
                .on_cancelled(&self.name, token, std::time::Instant::now());
        }
    }
}

/// Ask the breaker of `task` for a dispatch, as the Postgres worker does
/// after its deadline checks.
///
/// An activity with no breaker always runs. An open breaker runs no body:
///
/// - `Defer` puts the task back, spends no attempt and appends no event. The
///   delay comes from [`dispatch::circuit_defer`]. It never passes the total
///   deadline. The start budget starts again, as on Postgres.
/// - `FailFast` fails the task with the non-retryable `CircuitOpen` failure
///   of the core.
///
/// The claim takes no token for an activity with a breaker. An allowed call
/// takes it here, as on Postgres. So a short circuit spends no token. With
/// no token the task waits for the next one, and the breaker hears that the
/// call did not start.
///
/// A task that runs records its start before this function returns, at the
/// `sync` level of its claim. See [`record_start`]. A deferred task records
/// no start, as on Postgres.
///
/// A claim that an operator fail-now took returns [`BreakerAdmit::Lost`],
/// and no body runs, as on Postgres. The breaker hears that the call did not
/// start, and the rate token of the call goes back to its bucket.
fn breaker_admit<'a>(
    conn: &mut Connection,
    exec_id: ExecutionId,
    task: &ClaimedTask,
    spec: &ActivitySpec,
    owner: &RunOwner<'a>,
    claim_now: i64,
    sync: ClaimSync,
) -> SqliteResult<BreakerAdmit<'a>> {
    let breakers = owner.breakers;
    let tracked = breakers.has_policy(&task.name);
    match breaker_gate(breakers, task, claim_now) {
        BreakerGate::Allow(ticket) => {
            // The claim took the rate token of an untracked task.
            if tracked
                && let Some(key) = &task.dispatch.rate_limit_key
                && let dispatch::Token::NextAt(at) =
                    dispatch::take_token(conn, key, spec.dispatch.rate_limit.as_ref(), claim_now)?
            {
                // Dropping the ticket tells the breaker that the call did
                // not start.
                drop(ticket);
                queue::postpone_task(conn, &task.task_id, dispatch::capped_by_deadlines(task, at))?;
                record_rate_deferrals(owner, std::slice::from_ref(&task.name));
                return Ok(BreakerAdmit::Deferred);
            }
            // An error or a lost claim here drops the ticket, so the breaker
            // hears that the call did not start.
            if !record_start(
                conn,
                exec_id,
                task,
                owner.sessions.worker_id,
                sync,
                claim_now,
            )? {
                return Ok(BreakerAdmit::Lost);
            }
            Ok(BreakerAdmit::Run(ticket))
        }
        BreakerGate::Defer { run_at, start_at } => {
            queue::defer_task_to_new_start(conn, &task.task_id, run_at, start_at)?;
            // Postgres counts each deferral that it writes.
            owner.metrics.record_circuit_deferred(&task.name);
            Ok(BreakerAdmit::Deferred)
        }
        BreakerGate::Fail(error) => {
            // Postgres records a start before the `CircuitOpen` failure,
            // although no body runs. Both commit in one transaction here.
            // A lost claim writes nothing.
            let tx = conn.transaction()?;
            if !queue::claim_is_current(&tx, &task.task_id, task.attempt)? {
                return Ok(BreakerAdmit::Lost);
            }
            append_start(&tx, exec_id, task, owner.sessions.worker_id)?;
            finalize_within_tx(
                &tx,
                exec_id,
                task,
                1,
                claim_now,
                claim_now,
                Err(error.clone()),
                &[],
            )?;
            tx.commit()?;
            // Postgres records this short circuit as a failed attempt.
            record_attempt(
                owner.recorder(),
                task,
                std::time::Duration::ZERO,
                &Err(error),
                true,
            );
            Ok(BreakerAdmit::Failed)
        }
    }
}

/// Admit a task that its cycle started.
///
/// The cycle starts no task with a breaker, so the ticket tracks nothing. An
/// operator fail-now can take the task after the commit of the cycle. Its
/// claim is then lost, and no body runs, as in [`record_start`].
fn admit_started<'a>(
    conn: &Connection,
    task: &ClaimedTask,
    owner: &RunOwner<'a>,
) -> SqliteResult<BreakerAdmit<'a>> {
    if queue::claim_is_current(conn, &task.task_id, task.attempt)? {
        Ok(BreakerAdmit::Run(BreakerTicket::untracked(owner.breakers)))
    } else {
        Ok(BreakerAdmit::Lost)
    }
}

/// What the breaker of an activity says about one dispatch.
enum BreakerGate<'a> {
    /// The call runs. Report its outcome on the ticket.
    Allow(BreakerTicket<'a>),
    /// A `Defer` breaker is open. The task waits until `run_at`, with the
    /// new start deadline `start_at`, and spends no attempt.
    Defer { run_at: i64, start_at: Option<i64> },
    /// A `FailFast` breaker is open. The task fails with this
    /// non-retryable `CircuitOpen` failure.
    Fail(String),
}

/// Ask the breaker of `task` in `breakers` for one dispatch at `claim_now`.
///
/// The inline drain and a serving process of the task market share this
/// rule. An activity with no breaker always runs. An open `Defer` breaker
/// moves the task by [`dispatch::circuit_defer`], never past its total
/// deadline. Its start budget starts again, as on Postgres. An open
/// `FailFast` breaker fails the task with the `CircuitOpen` failure of the
/// core.
fn breaker_gate<'a>(
    breakers: &'a CircuitBreakerRegistry,
    task: &ClaimedTask,
    claim_now: i64,
) -> BreakerGate<'a> {
    let Some(policy) = breakers.policy(&task.name) else {
        return BreakerGate::Allow(BreakerTicket::untracked(breakers));
    };
    match breakers.on_dispatch(&task.name, std::time::Instant::now()) {
        DispatchDecision::Allow { token } => BreakerGate::Allow(BreakerTicket {
            breakers,
            name: task.name.clone(),
            token: Some(token),
        }),
        DispatchDecision::ShortCircuit {
            opened_at,
            retry_after,
        } => match policy.open_mode {
            autumn_harvest::policy::CircuitOpenMode::Defer => {
                let delay = dispatch::circuit_defer(retry_after, policy.cooldown);
                let run_at =
                    claim_now.saturating_add(crate::runtime::duration_to_millis_saturating(delay));
                let run_at = task
                    .schedule_to_close_at
                    .filter(|at| *at > 0)
                    .map_or(run_at, |at| run_at.min(at));
                BreakerGate::Defer {
                    run_at,
                    start_at: task.dispatch.restarted_start(run_at),
                }
            }
            autumn_harvest::policy::CircuitOpenMode::FailFast => {
                use autumn_harvest::failure::IntoActivityErrorString as _;
                BreakerGate::Fail(
                    autumn_harvest::failure::ActivityFailure::circuit_open(
                        &task.name,
                        opened_at,
                        retry_after,
                    )
                    .into_error_payload(),
                )
            }
        },
    }
}

/// Append `ActivityStarted` for the attempt of `task` whose body runs next.
///
/// Postgres appends this event after its dispatch gates, in its own
/// transaction, and only while the claim is held. This function does the
/// same.
///
/// The return is `false` when an operator fail-now took the claim. Then the
/// call writes no start, and the body must not run. The rate token that the
/// call took goes back to its bucket in the same transaction, as on
/// Postgres.
///
/// `sync` is the level of the claim commit. Under [`ClaimSync::Deferred`]
/// this commit is not synced either. A power loss that drops the start then
/// also drops the claim. The reopen reclaims the task, and the next attempt
/// writes a new start.
fn record_start(
    conn: &mut Connection,
    exec_id: ExecutionId,
    task: &ClaimedTask,
    worker_id: &str,
    sync: ClaimSync,
    claim_now: i64,
) -> SqliteResult<bool> {
    if sync == ClaimSync::Deferred {
        let mut relaxed = RelaxedSync::begin(conn)?;
        let recorded = record_start_tx(relaxed.conn, exec_id, task, worker_id, claim_now);
        // Restore the sync level first, so an error below cannot skip it.
        relaxed.restore()?;
        return recorded;
    }
    record_start_tx(conn, exec_id, task, worker_id, claim_now)
}

/// One transaction of [`record_start`].
fn record_start_tx(
    conn: &mut Connection,
    exec_id: ExecutionId,
    task: &ClaimedTask,
    worker_id: &str,
    claim_now: i64,
) -> SqliteResult<bool> {
    let tx = conn.transaction()?;
    let current = queue::claim_is_current(&tx, &task.task_id, task.attempt)?;
    if current {
        append_start(&tx, exec_id, task, worker_id)?;
    } else if let Some(key) = &task.dispatch.rate_limit_key {
        dispatch::refund_token(&tx, key, claim_now)?;
    }
    tx.commit()?;
    Ok(current)
}

/// Append `ActivityStarted` for `task` in the caller's transaction.
pub fn append_start(
    conn: &Connection,
    exec_id: ExecutionId,
    task: &ClaimedTask,
    worker_id: &str,
) -> SqliteResult<()> {
    store::append_event(
        conn,
        exec_id,
        &WorkflowEvent::ActivityStarted {
            activity_id: task.activity_id,
            worker_id: autumn_harvest::WorkerId::new(worker_id),
        },
    )
}

/// The breaker outcome of a body result, as on Postgres. Only a retryable
/// failure counts toward a trip.
fn breaker_outcome(task: &ClaimedTask, result: &Result<Value, String>) -> AttemptOutcome {
    match result {
        Ok(_) => AttemptOutcome::Success,
        Err(error) if failure_is_non_retryable(task, error) => AttemptOutcome::NonRetryableFailure,
        Err(_) => AttemptOutcome::RetryableFailure,
    }
}

/// True when `error` ends the task with no retry.
///
/// This is the classification of the core worker
/// (`failure::classify_activity_error`, issue #227). A typed payload with
/// `non_retryable: true` ends the task. So does a match on the policy's
/// `non_retryable_errors`. `parse_typed_payload` returns `Some` only for the
/// typed envelope. So a plain `Err(String)` never gets an `"Error"` class that
/// a policy could match (#227).
fn failure_is_non_retryable(task: &ClaimedTask, error: &str) -> bool {
    let typed = autumn_harvest::failure::parse_typed_payload(error);
    let payload_non_retryable = typed.as_ref().is_some_and(|f| f.non_retryable);
    let typed_error_type = typed.as_ref().map(|f| f.error_type.as_str());
    payload_non_retryable
        || task
            .retry_policy
            .as_ref()
            .is_some_and(|p| p.is_non_retryable(typed_error_type, error))
}

/// Run a ledger closure (issue #2275). A panic becomes the retryable
/// `HandlerPanic` failure, as for a plain closure. A failure keeps no call.
fn run_ledger_body(
    body: &LedgerActivityBody,
    input: &Value,
    claim_ms: i64,
) -> (Result<Value, String>, Vec<LlmCall>) {
    let at = autumn_harvest::time::from_millisecond_clamped(claim_ms);
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| body(input.clone(), at)))
        .unwrap_or_else(|payload| {
            Err(handler_panic_activity_envelope(
                autumn_harvest::error::panic_message(payload),
            ))
        });
    match result {
        Ok((output, calls)) => (Ok(output), calls),
        Err(error) => (Err(error), Vec::new()),
    }
}

/// Write the latest queued heartbeat of `task_id` to its row (issue #2024).
///
/// Only the last payload of a batch is written, because last write wins. A
/// failed write logs a warning and keeps the attempt alive, as the Postgres
/// flusher does.
///
/// A failed write keeps its checkpoint in `unsaved`, and the next poll
/// writes it again. [`schedule_checkpoint_retry`] wakes the drive for that
/// poll on the flush interval of the Postgres flusher. A codec that fails
/// for a time thus never loses the last checkpoint. A newer heartbeat
/// replaces the unsaved one.
///
/// A payload nested past the cap is dropped with a warning (issue #2216). The
/// next claim reads the checkpoint back, and `serde_json` cannot read that
/// payload. So the last good checkpoint stays. The dropped payload still
/// shows that the body is alive.
///
/// `try_recv` takes no Tokio coop budget, so the drain always empties the
/// channel. A body that waits for capacity wakes when the drain frees a slot.
/// With `wake`, a last `poll_recv` registers the waker of the drive. So a
/// heartbeat wakes the drive, and the watchdog moves at once.
///
/// Returns the send time of each heartbeat, in arrival order. A body that
/// blocks after a heartbeat delivers it late. So the time of the drain is not
/// the time of the heartbeat.
fn persist_heartbeats(
    sink: &mut HeartbeatSink<'_>,
    unsaved: &mut Option<Value>,
    task_id: &str,
    heartbeats: &mut Heartbeats,
    wake: Option<&mut std::task::Context<'_>>,
) -> Vec<std::time::Instant> {
    let mut latest = None;
    let mut sent = Vec::new();
    let mut take = |StampedHeartbeat {
                        details,
                        sent_order,
                        ..
                    }: StampedHeartbeat| {
        sent.push(sent_order);
        if autumn_harvest::payload_depth::nests_past_cap(&details) {
            tracing::warn!(
                task_id,
                cap_depth = crate::MAX_PAYLOAD_DEPTH,
                "dropped an activity heartbeat that nests past the depth cap"
            );
        } else {
            latest = Some(details);
        }
    };
    while let Ok(details) = heartbeats.try_recv() {
        take(details);
    }
    if let Some(cx) = wake {
        while let Poll::Ready(Some(details)) = heartbeats.poll_recv(cx) {
            take(details);
        }
    }
    if let Some(details) = latest.or_else(|| unsaved.take())
        && !sink.put(&details)
    {
        *unsaved = Some(details);
    }
    sent
}

/// Where the latest heartbeat of an attempt goes. An inline attempt writes
/// it to its task row. A remote attempt hands it to its serving process.
type HeartbeatSink<'a> = dyn PutHeartbeat + Send + 'a;

/// A store of the latest heartbeat of an attempt.
trait PutHeartbeat {
    /// Store `details`. `false` when the store failed, so the caller keeps
    /// the checkpoint for a later try.
    fn put(&mut self, details: &Value) -> bool;
}

/// A closure sink always takes its heartbeat. The remote attempt uses one.
impl<F: FnMut(&Value)> PutHeartbeat for F {
    fn put(&mut self, details: &Value) -> bool {
        self(details);
        true
    }
}

/// The heartbeat sink of an inline attempt: the task row of `task_id`.
struct RowSink<'a> {
    conn: &'a mut Connection,
    task_id: &'a str,
}

impl PutHeartbeat for RowSink<'_> {
    /// A failed write logs a warning and keeps the attempt alive, as the
    /// Postgres flusher does. It returns `false`, so the checkpoint waits
    /// for the next try.
    fn put(&mut self, details: &Value) -> bool {
        match queue::record_heartbeat(self.conn, self.task_id, details) {
            Ok(()) => true,
            Err(err) => {
                tracing::warn!(
                    task_id = self.task_id,
                    error = %err,
                    "failed to persist an activity heartbeat"
                );
                false
            }
        }
    }
}

/// The heartbeat sink of an inline attempt: the task row of `task_id`.
const fn row_sink<'a>(conn: &'a mut Connection, task_id: &'a str) -> RowSink<'a> {
    RowSink { conn, task_id }
}

/// True when a span with no heartbeat passes `timeout`.
///
/// The spans run from `last`, the previous heartbeat or the start, through
/// each send time of `sent`. The channel of one sender keeps the send order.
/// The auto heartbeat is a second sender, so the spans use the sorted times.
fn silent_between(
    last: std::time::Instant,
    sent: &[std::time::Instant],
    timeout: std::time::Duration,
) -> bool {
    let mut times = sent.to_vec();
    times.sort_unstable();
    let mut previous = last;
    times.into_iter().any(|at| {
        let span = at.saturating_duration_since(previous);
        previous = previous.max(at);
        span > timeout
    })
}

/// Freeze or read the four resolved activity defaults on a claimed task row
/// (issue #1068).
///
/// - `task.defaults_frozen == true`: `retry_policy`, `max_attempts`,
///   `start_to_close_ms` and the absolute `schedule_to_close_at` were resolved
///   at schedule time or by a prior claim. They are already loaded from the row
///   (a NULL column reads as `None`). Use them as they are and do NOT consult
///   the mutable registry. That keeps the retry and deadline contract of an
///   in-flight activity immutable. A crash, a reopen or a re-registration
///   under a changed spec cannot alter it. The Postgres engine freezes these on
///   the task-queue row too. Only the activity BODY comes from `spec`.
///
/// - `task.defaults_frozen == false`: the activity was scheduled before it was
///   registered. That late registration is a supported flow: the task waits
///   `PENDING` until the body appears. Resolve the defaults now from `spec`,
///   which is present: the caller releases an unregistered activity first.
///   Persist them and mark the row frozen. A later claim then reads the SAME
///   values, not a re-resolution against a changed registry.
///
///   The resolution mirrors the schedule-time freeze in
///   `apply_schedule_activity` and the pre-#1068 claim-time fallback (#1069).
///   The command override wins. It is stored as `task.retry_policy` and
///   `.start_to_close_ms` on the TYPED path. The RAW path falls back to the
///   spec's full `default_retry_policy` and `default_start_to_close`. Each
///   declared value takes the operator override of `overrides` first, as at
///   a schedule. The absolute deadline anchors to `scheduled_at`, which a retry requeue never
///   changes. Claim time would extend the budget by the registration wait, and
///   retries move `run_at` forward. For a normally registered activity,
///   `scheduled_at` is the schedule `now`. So the deadline is the pre-#1068
///   value, byte for byte.
///
/// [`drain_ready`] calls this **inside the `BEGIN IMMEDIATE` transaction of the
/// `RUNNING` claim** (issue #1068, #1080). `conn` is that open transaction. So
/// the freeze `UPDATE` and the `RUNNING` flip commit together. Separate commits
/// left a gap: a crash between them left a `RUNNING` unfrozen row. A reopen
/// reclaimed it `PENDING`, and a re-registration could freeze a CHANGED spec.
/// Now either both commit, or the row stays `PENDING` and unfrozen. Then the
/// freeze uses the spec registered at the first successful claim.
pub fn freeze_defaults_at_claim(
    conn: &Connection,
    exec_id: ExecutionId,
    task: &mut ClaimedTask,
    spec: &ActivitySpec,
    overrides: &autumn_harvest::run_defaults::RunDefaultsCache,
    activities: &HashMap<String, ActivitySpec>,
) -> SqliteResult<()> {
    if task.defaults_frozen {
        return Ok(());
    }
    // The declared values with the operator override applied. The first
    // claim of a late registration is its schedule, so the override applies
    // here, as at a schedule.
    let defaults = spec.schedule_defaults(&task.name, overrides, activities);
    // The command override's cap (stored as `task.max_attempts`) wins over
    // the cap of the resolved default policy.
    task.max_attempts = Some(
        task.max_attempts
            .unwrap_or_else(|| spec.attempts_under(defaults.retry_policy.as_ref())),
    );
    if task.retry_policy.is_none() {
        task.retry_policy.clone_from(&defaults.retry_policy);
    }
    if task.start_to_close_ms.is_none() {
        task.start_to_close_ms = defaults
            .start_to_close
            .map(crate::runtime::duration_to_millis_saturating);
    }
    // A workflow pause before this claim credited its span, as the shift on
    // Postgres moves a deadline set at the schedule.
    task.schedule_to_close_at = defaults.schedule_to_close.map(|d| {
        task.scheduled_at
            .saturating_add(task.close_credit_ms)
            .saturating_add(crate::runtime::duration_to_millis_saturating(d))
    });

    let retry_json = task
        .retry_policy
        .as_ref()
        .map(serde_json::to_string)
        .transpose()?;
    queue::freeze_task_defaults(
        conn,
        &task.task_id,
        retry_json.as_deref(),
        task.max_attempts,
        task.start_to_close_ms,
        task.schedule_to_close_at,
    )?;
    // The dispatch options freeze with the defaults. A start budget counts
    // from `scheduled_at`, as the total deadline does, plus the credit of
    // each hold. A command override of the budget already set the deadline,
    // and it wins.
    let dispatch = crate::dispatch::TaskDispatch::resolve(&spec.dispatch, || {
        store::execution_input(conn, exec_id)
    })?
    .with_defaults_of(&defaults);
    if task.schedule_to_start_at.is_none() {
        task.dispatch.schedule_to_start_ms = dispatch.schedule_to_start_ms;
        task.schedule_to_start_at = dispatch.schedule_to_start_ms.map(|ms| {
            task.scheduled_at
                .saturating_add(task.start_credit_ms)
                .saturating_add(ms)
        });
    }
    task.dispatch = crate::dispatch::TaskDispatch {
        schedule_to_start_ms: task.dispatch.schedule_to_start_ms,
        ..dispatch
    };
    if !task.dispatch.stores_nothing() {
        queue::set_dispatch_fields(
            conn,
            &task.task_id,
            &task.dispatch,
            task.schedule_to_start_at,
        )?;
    }
    if let (Some(key), Some(rate)) = (&task.dispatch.rate_limit_key, &spec.dispatch.rate_limit) {
        crate::dispatch::ensure_bucket(conn, key, rate.bucket(), task.scheduled_at)?;
    }
    task.defaults_frozen = true;
    Ok(())
}

/// True iff `history` holds an **unsettled** activity `ctx.race()` (issue #600,
/// #1069).
///
/// An open race marker (`race:{seq}`) is recorded on first dispatch to fix
/// the branch count. `settle_race` records the winner marker
/// (`race_winner:{seq}`). A race is unsettled when it has the first and not
/// the second.
///
/// The core lowers an activity or child race onto these two `MarkerRecorded` events.
/// They come from an inline `format!("race:{seq}")` / `format!("race_winner:{seq}")`
/// in `autumn_harvest::context`. There is no exported constant, so this matches
/// the naming convention, as [`signal_timeout_name`] matches the
/// `__signal_timeout:` timer-id convention. The timer and signal race
/// (`race_timer_signal_impl`) records NO `race:` marker. It has no
/// multi-branch drain to gate, so it is correctly not detected here.
/// `drive_one_cycle` uses this to decide whether [`drain_ready`] settles after
/// the first terminal. The committed open marker stays in history. So this also
/// covers backoff cycles, whose commands carry only `WaitForActivity`.
#[must_use]
pub fn history_has_unsettled_activity_race(history: &[WorkflowEvent]) -> bool {
    let mut open: std::collections::HashSet<&str> = std::collections::HashSet::new();
    let mut settled: std::collections::HashSet<&str> = std::collections::HashSet::new();
    for event in history {
        if let WorkflowEvent::MarkerRecorded { name, .. } = event {
            // `"race_winner:{seq}"` does not start with `"race:"`, so the two
            // prefixes are disjoint. The winner check comes first for clarity.
            if let Some(seq) = name.strip_prefix("race_winner:") {
                settled.insert(seq);
            } else if let Some(seq) = name.strip_prefix("race:") {
                open.insert(seq);
            }
        }
    }
    open.iter().any(|seq| !settled.contains(seq))
}

/// True iff this cycle's suspension `commands` OPEN an activity `ctx.race()`
/// (issue #600, #1069).
///
/// That is a `RecordMarker` whose name starts with `race:`. On the first
/// dispatch cycle, the open marker is a command and not yet in `history`. On
/// later cycles it is in history (see [`history_has_unsettled_activity_race`]).
/// Checking both covers each cycle of the race. A `race_winner:` marker does
/// not start with `race:`, so this never matches the settle cycle.
#[must_use]
pub fn commands_open_activity_race(commands: &[WorkflowCommand]) -> bool {
    commands.iter().any(|cmd| {
        matches!(cmd, WorkflowCommand::RecordMarker { name, .. } if name.starts_with("race:"))
    })
}

/// True iff an activity `ctx.race()` is in flight on this decision cycle
/// (issue #600, #1069).
///
/// Either `history` has an unsettled open marker
/// ([`history_has_unsettled_activity_race`]), or this cycle's `commands` open
/// one ([`commands_open_activity_race`]) before it reaches history. This gates
/// `settle_after_first_terminal` of [`drain_ready`].
#[must_use]
pub fn activity_race_in_flight(history: &[WorkflowEvent], commands: &[WorkflowCommand]) -> bool {
    history_has_unsettled_activity_race(history) || commands_open_activity_race(commands)
}

/// Encode a contained **activity** handler-panic message as the typed
/// `harvest_activity_failure_v1` envelope carrying the engine-reserved
/// [`ERROR_TYPE_HANDLER_PANIC`](autumn_harvest::failure) class (issue #782).
///
/// Mirrors the private `handler_panic_activity_envelope` of the Postgres
/// worker. It uses the same `pub` `autumn_harvest::failure` building blocks
/// ([`ActivityFailure::retryable`](autumn_harvest::failure::ActivityFailure::retryable)
/// and
/// [`IntoActivityErrorString::into_error_payload`](autumn_harvest::failure::IntoActivityErrorString)).
/// So a caught panic on this backend produces a byte-identical failure payload.
/// The failure is **retryable**. A caught panic follows the retry policy, and
/// its `HandlerPanic` class, as an ordinary `Err(String)` does.
fn handler_panic_activity_envelope(message: String) -> String {
    use autumn_harvest::failure::{ERROR_TYPE_HANDLER_PANIC, IntoActivityErrorString as _};
    autumn_harvest::failure::ActivityFailure::retryable(ERROR_TYPE_HANDLER_PANIC, message)
        .into_error_payload()
}

/// Encode an activity-result cap violation as the typed
/// `harvest_activity_failure_v1` envelope with `error_type = "PayloadTooLarge"`
/// and `non_retryable = true` (issue #252, #1069).
///
/// This mirrors `handle_activity_result` of the Postgres worker. An oversized
/// SUCCESSFUL result is refused, and a non-retryable `ActivityFailed` takes the
/// place of `ActivityCompleted`. No unbounded result row is stored. The
/// envelope takes the same terminal path as the `Err` arm of
/// [`finalize_within_tx`]. So `parse_error_payload_full` derives the typed
/// metadata, as Postgres `finalize_activity_failure` does, and the histories
/// match byte for byte. The `pub` `autumn_harvest::failure` primitives build
/// it, so no core export is needed.
fn payload_too_large_activity_envelope(activity_name: &str, observed: u64, cap: u64) -> String {
    use autumn_harvest::failure::IntoActivityErrorString as _;
    autumn_harvest::failure::ActivityFailure::non_retryable(
        "PayloadTooLarge",
        format!(
            "activity '{activity_name}' result exceeds cap: {observed} bytes (cap {cap} bytes)"
        ),
    )
    .into_error_payload()
}

/// The signal name of a `wait_for_signal_timeout` / `receive_signal_timeout`
/// race deadline timer, or `None` if `timer_id` is not one.
///
/// The core arms that deadline timer with the id `__signal_timeout:{seq}:{name}`
/// (an inline `format!` in `autumn_harvest::context`, issue #476). There is no
/// exported constant, so this matches the prefix convention. Only THAT timer
/// may be recorded ahead of the signal in [`SignalIngest::plan`]. An unrelated
/// durable timer armed in the same batch must not.
///
/// It strips the prefix and splits on the colon after the seq, not with a
/// `LIKE` pattern. So a signal name that contains `:`, `%` or `_` still
/// matches exactly.
fn signal_timeout_name(timer_id: &str) -> Option<&str> {
    timer_id
        .strip_prefix("__signal_timeout:")
        .and_then(|rest| rest.split_once(':'))
        .map(|(_seq, name)| name)
}

/// The row that one planned ingest event consumes.
enum IngestRow {
    /// A `harvest_timers` row, by timer id.
    Timer(String),
    /// A `harvest_signals` row, by `signal_seq`.
    Signal(i64),
}

/// Every staged signal of a run, planned as events for one decision cycle
/// (issue #2020).
///
/// The plan reads storage but writes nothing. Replay sees [`Self::events`] in
/// memory. The transaction that persists the cycle outcome then calls
/// [`Self::apply`] first. A discarded cycle thus leaves every signal staged.
///
/// This mirrors the Postgres task-preparation ingest. Every signal reaches
/// history before the workflow runs, so `drain_signals`, `try_receive_signal`
/// and push handlers see it.
#[must_use]
pub struct SignalIngest {
    planned: Vec<(WorkflowEvent, IngestRow)>,
    /// The plain JSON bytes of the planned events, an estimate of their
    /// stored size.
    bytes: u64,
}

/// The room that the history caps leave for one plan (issue #2023).
///
/// `None` is unlimited. The plan checks the room before each event and stops
/// once the room is full. It then holds at most one event past the room,
/// which makes the cap check fail the run. So a signal flood never loads past
/// the caps into memory.
///
/// The byte room is a bound on memory, not a cap decision. The plan counts
/// the plain JSON of each event. A payload codec can store an event in more
/// or fewer bytes. The cap check then reads the stored rows and decides.
#[derive(Debug, Clone, Copy, Default)]
pub struct IngestBudget {
    events: Option<u64>,
    bytes: Option<u64>,
}

impl IngestBudget {
    /// The room left under `policy` by a history of `count` events and
    /// `bytes` stored bytes.
    #[must_use]
    pub fn remaining(policy: WorkflowHistoryPolicy, count: u64, bytes: u64) -> Self {
        Self {
            events: policy.event_hard_cap().map(|cap| cap.saturating_sub(count)),
            bytes: policy.byte_hard_cap().map(|cap| cap.saturating_sub(bytes)),
        }
    }

    /// True once `events` planned events and `bytes` planned bytes fill it.
    fn is_full(self, events: usize, bytes: u64) -> bool {
        let events = u64::try_from(events).unwrap_or(u64::MAX);
        self.events.is_some_and(|room| events >= room)
            || self.bytes.is_some_and(|room| bytes >= room)
    }
}

impl SignalIngest {
    /// Plan every undelivered signal of `exec_id`, in arrival order.
    ///
    /// Before each signal, the plan fires each due deadline timer of that
    /// signal name whose `fire_at` is at or before the signal arrival (issue
    /// #476). So a late signal cannot win a signal-or-deadline race, also when
    /// several races share the name. Each deadline fires at most once.
    ///
    /// An unrelated due timer stays for [`drain_ready`]. A `TimerFired` ahead
    /// of a `SignalReceived` that it does not race wedges replay (issue #1071).
    ///
    /// The plan stops when it fills `budget`. Later signals stay staged.
    pub fn plan(
        conn: &Connection,
        exec_id: ExecutionId,
        now: i64,
        budget: IngestBudget,
    ) -> SqliteResult<Self> {
        // One read of the due deadlines, grouped by signal name in `fire_at`
        // order. Each name keeps a cursor, so the plan is O(signals + timers).
        let mut deadlines: HashMap<String, std::collections::VecDeque<(String, i64)>> =
            HashMap::new();
        for (timer_id, fire_at) in queue::due_timers_with_deadlines(conn, exec_id, now)? {
            if let Some(name) = signal_timeout_name(&timer_id) {
                deadlines
                    .entry(name.to_string())
                    .or_default()
                    .push_back((timer_id, fire_at));
            }
        }
        let mut plan = Self {
            planned: Vec::new(),
            bytes: 0,
        };
        store::for_each_pending_signal(conn, exec_id, |signal| {
            // The budget holds per event. A deadline fired without its signal
            // is still in order, because it came due before the signal arrived.
            if let Some(due) = deadlines.get_mut(&signal.name) {
                while due
                    .front()
                    .is_some_and(|(_, fire_at)| *fire_at <= signal.received_at)
                {
                    if budget.is_full(plan.planned.len(), plan.bytes) {
                        return Ok(false);
                    }
                    if let Some((timer_id, _)) = due.pop_front() {
                        let event = WorkflowEvent::TimerFired {
                            timer_id: TimerId::new(timer_id.clone()),
                        };
                        plan.push(event, IngestRow::Timer(timer_id))?;
                    }
                }
            }
            if budget.is_full(plan.planned.len(), plan.bytes) {
                return Ok(false);
            }
            let event = WorkflowEvent::SignalReceived {
                signal_name: signal.name,
                payload: signal.payload,
            };
            plan.push(event, IngestRow::Signal(signal.seq))?;
            Ok(true)
        })?;
        Ok(plan)
    }

    /// Add one event and count its plain JSON bytes.
    fn push(&mut self, event: WorkflowEvent, row: IngestRow) -> SqliteResult<()> {
        let bytes = serde_json::to_string(&event)?.len() as u64;
        self.bytes = self.bytes.saturating_add(bytes);
        self.planned.push((event, row));
        Ok(())
    }

    /// Keep the first `len` planned events. The rest stay staged.
    ///
    /// # Errors
    ///
    /// Returns a serialization error.
    pub fn truncate(&mut self, len: usize) -> SqliteResult<()> {
        self.planned.truncate(len);
        let mut bytes = 0_u64;
        for (event, _) in &self.planned {
            let size = serde_json::to_string(event)?.len() as u64;
            bytes = bytes.saturating_add(size);
        }
        self.bytes = bytes;
        Ok(())
    }

    /// The number of planned events.
    ///
    /// The cap check of a cycle counts the stored bytes of this many rows
    /// after the stored history.
    pub const fn len(&self) -> usize {
        self.planned.len()
    }

    /// Whether the plan delivers at least one signal.
    pub fn has_signals(&self) -> bool {
        self.planned
            .iter()
            .any(|(_, row)| matches!(row, IngestRow::Signal(_)))
    }

    /// The planned events, in history order.
    pub fn events(&self) -> impl Iterator<Item = &WorkflowEvent> {
        self.planned.iter().map(|(event, _)| event)
    }

    /// Append the planned events and consume their rows.
    ///
    /// Call it inside the cycle transaction, before any other append. Returns
    /// `true` if it appended an event.
    pub fn apply(&self, conn: &Connection, exec_id: ExecutionId) -> SqliteResult<bool> {
        for (event, row) in &self.planned {
            store::append_event(conn, exec_id, event)?;
            match row {
                IngestRow::Timer(timer_id) => queue::mark_timer_fired(conn, exec_id, timer_id)?,
                IngestRow::Signal(seq) => store::mark_signal_delivered(conn, *seq)?,
            }
        }
        Ok(!self.planned.is_empty())
    }
}

/// [`finalize_attempt`], with `true` for a terminal event. The unit tests
/// call it.
#[cfg(test)]
#[allow(clippy::too_many_arguments)]
pub fn finalize_activity_result(
    conn: &mut Connection,
    exec_id: ExecutionId,
    task: &ClaimedTask,
    max_attempts: u32,
    now: i64,
    failure_now: i64,
    result: Result<serde_json::Value, String>,
    llm_calls: &[LlmCall],
    staged_writes: Option<StagedWrites>,
) -> SqliteResult<bool> {
    let result = refuse_oversized_result(conn, task, result)?;
    finalize_attempt(
        conn,
        exec_id,
        task,
        max_attempts,
        (now, failure_now),
        result,
        llm_calls,
        (staged_writes, Opening::Inline),
    )
    .map(Finalized::produced)
}

/// Finalize one activity attempt in a **single transaction** (AC7).
///
/// The audit record, the terminal event (on success or the last retry) and the
/// task-row move (`DONE` or requeue) commit together or not at all.
///
/// Returns [`Finalized::Terminal`] if a terminal event was appended, so the
/// run may progress, and [`Finalized::Retried`] for a requeue.
/// A crash before the commit leaves the task `RUNNING` for orphan reclaim. A
/// crash after it leaves a clean `DONE` row. The history then holds the start
/// of the attempt and one terminal event.
///
/// A completion also writes `llm_calls` to the cost ledger in the same
/// transaction (issue #2275). Any other outcome drops them. The staged
/// write ledger entries of the attempt follow the same rule (issue #3073).
///
/// A task that is no longer `RUNNING` at its claimed attempt writes nothing,
/// and the call returns [`Finalized::Quiet`]. An operator fail-now while the
/// body ran has then recorded the one terminal event. The session steps call
/// [`finalize_within_tx`] directly, because no body runs before them.
#[allow(clippy::too_many_arguments)]
fn finalize_attempt(
    conn: &mut Connection,
    exec_id: ExecutionId,
    task: &ClaimedTask,
    max_attempts: u32,
    (now, failure_now): (i64, i64),
    result: Result<serde_json::Value, String>,
    llm_calls: &[LlmCall],
    (staged_writes, opening): (Option<StagedWrites>, Opening<'_>),
) -> SqliteResult<Finalized> {
    let tx = conn.transaction()?;
    // A result whose claim is lost writes nothing, not even its attempt row.
    // An operator fail-now has then recorded the one terminal event.
    if !opening.open(&tx, task)? {
        return Ok(Finalized::Quiet);
    }
    let settled = finalize_checked_within_tx(
        &tx,
        exec_id,
        task,
        max_attempts,
        (now, failure_now),
        result,
        llm_calls,
        staged_writes,
    )?;
    tx.commit()?;
    Ok(settled)
}

/// How one finalize left an activity task.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Finalized {
    /// The finalize appended a terminal event, so the run wakes.
    Terminal,
    /// The task went back to the queue for its next attempt.
    Retried,
    /// The finalize wrote nothing that wakes the run, as for a lost claim.
    Quiet,
}

impl Finalized {
    /// The outcome of a finalize that appends a terminal event when
    /// `terminal` is `true`, and that never retries.
    const fn from_terminal(terminal: bool) -> Self {
        if terminal {
            Self::Terminal
        } else {
            Self::Quiet
        }
    }

    /// Whether the finalize appended a terminal event.
    const fn produced(self) -> bool {
        matches!(self, Self::Terminal)
    }
}

/// Record `harvest.activity.retries` for a task that went back to the queue.
///
/// Postgres records it once for each requeue that it applies, on the queue
/// of the task. A seal at the total deadline, a terminal failure and a lost
/// claim record nothing.
fn record_retry(metrics: &dyn MetricsRecorder, task: &ClaimedTask, settled: Finalized) {
    if settled == Finalized::Retried {
        metrics.record_activity_retried(&task.name, &task.queue);
    }
}

/// The clocks of one finalize: the cycle `now`, the finalize time, the real
/// runtime of the body and the clock seam.
type BodyClock<'a> = (
    i64,
    i64,
    std::time::Duration,
    &'a (dyn Fn() -> i64 + Send + Sync),
);

/// Read the total deadline in force into `task`, see
/// [`crate::pause::close_deadline`]. A task with no row keeps its copy.
///
/// A remote result can come back while its run is paused. Its finalize
/// then times out nothing on the total deadline, and after the resume the
/// moved deadline applies. An inline body needs no read. The driver holds
/// the writer lock of the file while the body runs, and a pause goes
/// through the driver. So no pause and no resume land in an inline body.
pub fn refresh_close_deadline(conn: &Connection, task: &mut ClaimedTask) -> SqliteResult<()> {
    task.schedule_to_close_at =
        crate::pause::close_deadline(conn, &task.task_id)?.or(task.schedule_to_close_at);
    Ok(())
}

/// Returns the timeout that an attempt overran, if any.
///
/// Start-to-close comes first, so an overrun of both records `StartToClose`.
/// The caller reads the total deadline in force first, see
/// [`refresh_close_deadline`].
fn post_body_timeout(
    elapsed: std::time::Duration,
    task: &ClaimedTask,
    finalize_now: i64,
) -> Option<TimeoutType> {
    if start_to_close_exceeded(elapsed, task.start_to_close_ms) {
        Some(TimeoutType::StartToClose)
    } else if schedule_to_close_exceeded(finalize_now, task.schedule_to_close_at) {
        Some(TimeoutType::ScheduleToClose)
    } else {
        None
    }
}

/// Finalize the body result of `task`, through the result writer when the
/// task has one. See [`BodyClock`] for `clock`.
///
/// The upload of a writer result runs after the post-body deadline checks.
/// The upload can take any time. So the checks run again after the upload,
/// with a fresh clock, and the upload time counts toward start-to-close. The
/// Postgres timeout scanner times out a `RUNNING` row past its deadline,
/// whatever its result. This backend has no scanner, so it seals the timeout
/// inline. A timeout writes no reference row. The orphan sweep reclaims the
/// blob, as it does for a lost claim.
#[allow(clippy::too_many_arguments)]
async fn finalize_body_result(
    conn: &mut Connection,
    exec_id: ExecutionId,
    store: Option<ResultStore<'_>>,
    task: &ClaimedTask,
    max_attempts: u32,
    clock: BodyClock<'_>,
    result: Result<Value, String>,
    llm_calls: &[LlmCall],
    (staged_writes, opening): (Option<StagedWrites>, Opening<'_>),
) -> SqliteResult<BodyFinalized> {
    let (now, mut finalize_now, elapsed, failure_now) = clock;
    let succeeded = result.is_ok();
    let uploads = store.is_some() && task.result_writer && result.is_ok();
    let upload_started = std::time::Instant::now();
    let (result, stored) = store_writer_result(store, task, result).await;
    if uploads {
        finalize_now = failure_now();
        let attempt = elapsed.saturating_add(upload_started.elapsed());
        if let Some(timeout) = post_body_timeout(attempt, task, finalize_now) {
            return finalize_timed_out_attempt(
                conn,
                exec_id,
                task,
                max_attempts,
                (now, finalize_now),
                timeout,
                opening,
            )
            .map(|settled| BodyFinalized {
                settled,
                refused: None,
            });
        }
    }
    let result = match stored {
        Some(_) => result,
        None => refuse_oversized_result(conn, task, result)?,
    };
    let refused = match &result {
        Err(error) if succeeded => Some(error.clone()),
        _ => None,
    };
    let settled = match stored {
        Some(stored) => finalize_stored_result(
            conn,
            exec_id,
            task,
            finalize_now,
            &stored,
            llm_calls,
            (staged_writes, opening),
        )
        .map(Finalized::from_terminal),
        None => finalize_attempt(
            conn,
            exec_id,
            task,
            max_attempts,
            (now, finalize_now),
            result,
            llm_calls,
            (staged_writes, opening),
        ),
    }?;
    Ok(BodyFinalized { settled, refused })
}

/// How the finalize of a body result left its task, and the failure that
/// took the place of a successful body result, if any.
///
/// The finalize refuses a successful result that it cannot store: a failed
/// upload, a reserved key, or a result past its caps. The attempt then
/// counts as that failure, as a Postgres worker counts it after its result
/// write.
struct BodyFinalized {
    settled: Finalized,
    refused: Option<String>,
}

impl BodyFinalized {
    /// The outcome that the attempt metrics and the outlier window count:
    /// `body` with the refusal in place of its success.
    fn counted(&self, body: &Result<Value, String>) -> Result<Value, String> {
        self.refused
            .as_ref()
            .or_else(|| body.as_ref().err())
            .map_or(Ok(Value::Null), |error| Err(error.clone()))
    }
}

/// Store the result of a writer task in the payload store.
///
/// This mirrors the Postgres worker. The upload runs once, before the
/// transaction opens. A task with no writer flag, a failure and a result
/// nested past the depth cap come back as they are. The finalize then
/// refuses the deep result.
///
/// A writer task on a worker with no store records its value inline. A value
/// that holds the reserved key would then read as a reference, so it fails
/// with the Postgres `ReservedResultKey` failure.
///
/// A failed upload becomes a retryable failure. The Postgres worker leaves
/// that claim to its lease. This backend has no lease scanner, so the retry
/// policy decides.
async fn store_writer_result(
    store: Option<ResultStore<'_>>,
    task: &ClaimedTask,
    result: Result<Value, String>,
) -> (Result<Value, String>, Option<StoredResult>) {
    use autumn_harvest::failure::IntoActivityErrorString as _;
    let output = match result {
        Ok(output) if task.result_writer => output,
        other => return (other, None),
    };
    let Some(store) = store else {
        if output.get(STORED_RESULT_KEY).is_none() {
            return (Ok(output), None);
        }
        let error = autumn_harvest::failure::ActivityFailure::non_retryable(
            "ReservedResultKey",
            format!(
                "activity '{}' result carries the reserved key '{STORED_RESULT_KEY}' and \
                 this worker has no PayloadStore to write it",
                task.name
            ),
        )
        .into_error_payload();
        return (Err(error), None);
    };
    if autumn_harvest::payload_depth::nests_past_cap(&output) {
        return (Ok(output), None);
    }
    let written = StoredResult::write(
        store.offloader.store().as_ref(),
        store.codecs,
        task.activity_id,
        &output,
    )
    .await;
    match written {
        Ok(stored) => (Ok(output), Some(stored)),
        Err(error) => (
            Err(format!(
                "activity '{}' result was not stored in the PayloadStore: {error}",
                task.name
            )),
            None,
        ),
    }
}

/// Record the stored result of a writer task, as Postgres does.
///
/// `ActivityCompleted.output` holds the reference, and the codecs encode it
/// in history. The reference row commits with the event, so retention can
/// delete the blob with its last run. A stored result skips the result cap,
/// because its value is out of line. A lost claim writes nothing and leaves
/// the blob to the orphan sweep.
fn finalize_stored_result(
    conn: &mut Connection,
    exec_id: ExecutionId,
    task: &ClaimedTask,
    failure_now: i64,
    stored: &StoredResult,
    llm_calls: &[LlmCall],
    (staged_writes, opening): (Option<StagedWrites>, Opening<'_>),
) -> SqliteResult<bool> {
    let tx = conn.transaction()?;
    if !opening.open(&tx, task)? {
        return Ok(false);
    }
    let output = stored.to_recorded_value();
    store::record_reference_attempt(&tx, exec_id, &task.name, task.attempt + 1, &output)?;
    let blob = autumn_harvest::payload_store::OffloadedRef {
        blob_key: stored.key.clone(),
        store_id: stored.store_id.clone(),
        byte_len: stored.len,
    };
    crate::payload_refs::insert_refs(&tx, exec_id, &[blob], failure_now)?;
    let produced = record_completion(
        &tx,
        exec_id,
        task,
        Completion::Stored(output),
        failure_now,
        llm_calls,
        staged_writes,
    )?;
    tx.commit()?;
    Ok(produced)
}

/// The output of a completion, and whether it may go to the payload store.
enum Completion {
    /// A result that the store takes when it passes the offload threshold.
    Value(serde_json::Value),
    /// The reference of a stored result. It is already out of line, so it
    /// stays inline, as on Postgres.
    Stored(serde_json::Value),
}

/// Append `ActivityCompleted` for `task` and close its row, in the caller's
/// transaction.
fn record_completion(
    conn: &Connection,
    exec_id: ExecutionId,
    task: &ClaimedTask,
    output: Completion,
    failure_now: i64,
    llm_calls: &[LlmCall],
    staged_writes: Option<StagedWrites>,
) -> SqliteResult<bool> {
    let seq = match output {
        Completion::Value(output) => store::append_event_seq(
            conn,
            exec_id,
            &WorkflowEvent::ActivityCompleted {
                activity_id: task.activity_id,
                output,
            },
        )?,
        Completion::Stored(output) => store::append_event_seq_inline(
            conn,
            exec_id,
            &WorkflowEvent::ActivityCompleted {
                activity_id: task.activity_id,
                output,
            },
        )?,
    };
    // The ledger rows commit with the completion event, as on Postgres
    // (issue #2275). The key is the `seq` of that event.
    crate::llm_ledger::insert_rows(conn, exec_id, seq, &task.name, llm_calls, failure_now)?;
    // The write ledger rows commit with the event too, as on Postgres (issue
    // #3073).
    if let Some(staged) = staged_writes {
        crate::write_ledger::insert_staged(conn, staged)?;
    }
    // A completed member pushes the lease of its session, as on Postgres.
    // So a long member does not use up the idle time.
    if let Some(session) = task.session_id {
        crate::session::refresh_lease(conn, session, failure_now)?;
    }
    queue::finish_task(conn, &task.task_id)?;
    Ok(true)
}

/// The transactional body of [`finalize_attempt`].
///
/// A caller can run it inside its own transaction. The finalize atomicity tests
/// call it and then *drop the transaction without a commit*. That proves the
/// three writes roll back together.
#[allow(clippy::too_many_arguments)]
pub fn finalize_within_tx(
    conn: &Connection,
    exec_id: ExecutionId,
    task: &ClaimedTask,
    max_attempts: u32,
    now: i64,
    failure_now: i64,
    result: Result<serde_json::Value, String>,
    llm_calls: &[LlmCall],
) -> SqliteResult<bool> {
    finalize_within_tx_with_writes(
        conn,
        exec_id,
        task,
        max_attempts,
        now,
        failure_now,
        result,
        llm_calls,
        None,
    )
    .map(Finalized::produced)
}

/// [`finalize_within_tx`], with the staged write ledger entries of the
/// attempt (issue #3073). Only a completion stores them.
#[allow(clippy::too_many_arguments)]
fn finalize_within_tx_with_writes(
    conn: &Connection,
    exec_id: ExecutionId,
    task: &ClaimedTask,
    max_attempts: u32,
    now: i64,
    failure_now: i64,
    result: Result<serde_json::Value, String>,
    llm_calls: &[LlmCall],
    staged_writes: Option<StagedWrites>,
) -> SqliteResult<Finalized> {
    let result = refuse_oversized_result(conn, task, result)?;
    finalize_checked_within_tx(
        conn,
        exec_id,
        task,
        max_attempts,
        (now, failure_now),
        result,
        llm_calls,
        staged_writes,
    )
}

/// The result of `task` after the result caps of its finalize.
///
/// This enforces the activity-result cap (issue #252, #1069), as
/// `handle_activity_result` of the Postgres worker does. An oversized
/// SUCCESSFUL result is NOT stored as `ActivityCompleted`. That would bloat
/// history and show a success that other backends refuse. It becomes a
/// non-retryable `PayloadTooLarge` envelope on the terminal-failure path
/// of the finalize, so it fails on the first attempt. This runs BEFORE
/// `store::record_attempt`, so the audit row, the terminal decision and the event
/// all show the same outcome. The core context enforces the INPUT cap at
/// schedule time. The executor leaves the result cap to the worker
/// (`with_payload_caps(.., 0 /*result*/, ..)`). The cap is the larger of
/// the declared `max_result_bytes` and the global
/// `DEFAULT_MAX_ACTIVITY_RESULT_BYTES` (2 MiB), as on Postgres. So a
/// declared cap raises the global cap and never lowers it. The cap is
/// never zero, so the check always runs.
///
/// A result nested past the depth cap fails the same way (issue #2216).
/// Check the depth first, because the size check serializes the whole value.
///
/// A result over the offload threshold goes to the payload store, and
/// history keeps its reference. So the cap counts the reference and does
/// not apply, as on Postgres.
fn refuse_oversized_result(
    conn: &Connection,
    task: &ClaimedTask,
    result: Result<serde_json::Value, String>,
) -> SqliteResult<Result<serde_json::Value, String>> {
    let offload = crate::codec::offload_threshold(conn)?;
    Ok(refuse_result_over_cap(
        &task.name,
        task.dispatch.max_result_bytes,
        offload,
        result,
    ))
}

/// Refuse a successful `result` of the activity `name` that nests past the
/// depth cap, or that passes its result cap and stays inline. See
/// [`size_refusal`].
fn refuse_result_over_cap(
    name: &str,
    max_result_bytes: Option<u64>,
    offload: Option<u64>,
    result: Result<serde_json::Value, String>,
) -> Result<serde_json::Value, String> {
    match autumn_harvest::payload_depth::refuse_deep_result(name, result) {
        Ok(output) => {
            size_refusal(name, max_result_bytes, offload, &output).map_or(Ok(output), Err)
        }
        other => other,
    }
}

/// The `PayloadTooLarge` failure of a successful `output` of the activity
/// `name` that passes its result cap and stays inline, if any.
///
/// `max_result_bytes` raises the default cap. A result over `offload` goes
/// out of line, so the cap counts its reference and does not apply. A
/// serving process runs the same rule with the facts of the publish, so its
/// outlier window counts what the driver records.
fn size_refusal(
    name: &str,
    max_result_bytes: Option<u64>,
    offload: Option<u64>,
    output: &serde_json::Value,
) -> Option<String> {
    let cap = autumn_harvest::builder::raised_payload_cap(
        max_result_bytes,
        DEFAULT_MAX_ACTIVITY_RESULT_BYTES,
    );
    if cap == 0 {
        return None;
    }
    let observed = serde_json::to_string(output).map_or(0, |s| s.len() as u64);
    (observed > cap && offload.is_none_or(|bytes| observed <= bytes))
        .then(|| payload_too_large_activity_envelope(name, observed, cap))
}

/// [`finalize_within_tx_with_writes`] for a result that passed
/// [`refuse_oversized_result`].
#[allow(clippy::too_many_arguments)]
fn finalize_checked_within_tx(
    conn: &Connection,
    exec_id: ExecutionId,
    task: &ClaimedTask,
    max_attempts: u32,
    (now, failure_now): (i64, i64),
    result: Result<serde_json::Value, String>,
    llm_calls: &[LlmCall],
    staged_writes: Option<StagedWrites>,
) -> SqliteResult<Finalized> {
    let attempt_num = task.attempt + 1;
    store::record_attempt(conn, exec_id, &task.name, attempt_num, &result)?;

    match result {
        Ok(output) => record_completion(
            conn,
            exec_id,
            task,
            Completion::Value(output),
            failure_now,
            llm_calls,
            staged_writes,
        )
        .map(Finalized::from_terminal),
        Err(error) => {
            // Classify the failure as the core worker does. A non-retryable
            // failure fails at once with no more retries. Else this worker
            // would retry such an error up to `max_attempts` and could repeat
            // side effects (#1069). See [`failure_is_non_retryable`].
            let non_retryable = failure_is_non_retryable(task, &error);

            if attempt_num < max_attempts && !non_retryable {
                // Store the message the way Postgres does: a typed payload
                // keeps only its message (issue #2024).
                let previous = autumn_harvest::failure::parse_error_payload_full(&error).message;
                requeue_for_retry(
                    conn,
                    exec_id,
                    task,
                    attempt_num,
                    now,
                    failure_now,
                    &previous,
                    TimeoutType::ScheduleToClose,
                )
            } else {
                // Terminal (attempts exhausted or non-retryable): the failure
                // goes to the event log. Decode the envelope with
                // `parse_error_payload_full` (#1069). Then `ActivityFailed` has
                // the same typed metadata as Postgres `finalize_activity_failure`:
                // `error_type`, `details`, `non_retryable` and the human
                // `message`, never the raw envelope. Typed-failure histories thus
                // match across backends (AC5). A legacy `Err(String)` decodes to
                // `error_type = "Error"` and `message = error`, so its stored
                // form does not change.
                let failure = autumn_harvest::failure::parse_error_payload_full(&error);
                store::append_event(
                    conn,
                    exec_id,
                    &WorkflowEvent::ActivityFailed {
                        activity_id: task.activity_id,
                        error: failure.message,
                        attempt: attempt_num,
                        error_type: failure.error_type,
                        non_retryable: failure.non_retryable,
                        details: failure.details,
                    },
                )?;
                queue::finish_task(conn, &task.task_id)?;
                Ok(Finalized::Terminal)
            }
        }
    }
}

/// The outcome of one run of an activity body.
struct BodyRun {
    /// The body result, or the encoded failure.
    result: Result<Value, String>,
    /// The LLM calls of the attempt, with their latency filled.
    llm_calls: Vec<LlmCall>,
    /// The write ledger entries of the attempt (issue #3073). Only a
    /// completion stores them.
    staged_writes: Option<StagedWrites>,
    /// The real runtime of the body.
    elapsed: std::time::Duration,
    /// `true` when the attempt broke its heartbeat timeout.
    silent: bool,
}

impl BodyRun {
    /// The run of a body that never started, with the failure that stopped
    /// it.
    const fn refused(failure: String) -> Self {
        Self {
            result: Err(failure),
            llm_calls: Vec::new(),
            staged_writes: None,
            elapsed: std::time::Duration::ZERO,
            silent: false,
        }
    }
}

/// Run the body of a claimed task once, outside any transaction.
async fn run_body(
    conn: &mut Connection,
    exec_id: ExecutionId,
    owner: &RunOwner<'_>,
    task: &ClaimedTask,
    spec: &ActivitySpec,
    claim_now: i64,
    max_attempts: u32,
) -> SqliteResult<BodyRun> {
    // The body runs OUTSIDE any transaction, at-least-once (see module docs).
    //
    // Contain a panicking body (issue #782 analog). An unwind would skip the
    // finalize and requeue step and leave the row `RUNNING`. The claim
    // query selects only `PENDING`, and one process has no live-peer
    // poison-pill net, so the run would wedge. A caught panic takes the
    // normal `Err(msg)` path: `finalize_attempt` records the attempt
    // and follows the retry policy. `AssertUnwindSafe` is sound: the closure
    // only reads `spec.body` and `task.input`, and a caught panic discards
    // its result. The Postgres worker contains handler panics the same way.
    //
    // `Instant` measures the real runtime of the body, not the logical
    // `now`. Start-to-close is a real budget. The caller compares `elapsed`
    // with it, see [`start_to_close_exceeded`].
    //
    // The LLM calls of the attempt (issue #2275) come from a ledger
    // closure or from the `ActivityContext`. Only a completion writes them.
    let started = std::time::Instant::now();
    let mut llm_calls = Vec::new();
    let mut staged_writes = None;
    let mut silent = false;
    let result = match &spec.body {
        ActivityRunner::Closure(body) => {
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| body(task.input.clone())))
                .unwrap_or_else(|payload| {
                    // Encode the panic as the typed `harvest_activity_failure_v1`
                    // envelope with `error_type = "HandlerPanic"` (issue #782,
                    // #1069), not as a plain string. The finalize path reads both
                    // the retry class (`parse_typed_payload`) and the terminal
                    // `ActivityFailed` metadata (`parse_error_payload_full`) from
                    // it. So a policy that marks `HandlerPanic` non-retryable
                    // fails the task after ONE attempt. The terminal event matches
                    // the Postgres caught-panic path byte for byte. Otherwise the
                    // panic follows the retry policy as `Err(String)` does. The
                    // message is the raw panic message, as in the core envelope.
                    Err(handler_panic_activity_envelope(
                        autumn_harvest::error::panic_message(payload),
                    ))
                })
        }
        ActivityRunner::Ledger(body) => {
            let (result, calls) = run_ledger_body(body, &task.input, claim_now);
            llm_calls = calls;
            result
        }
        ActivityRunner::Handler(handler) => {
            let ctx = activity_context(exec_id, owner, task, claim_now, max_attempts);
            let ctx = with_llm_budget(conn, exec_id, owner, ctx, claim_now)?;
            let run = run_handler(&mut row_sink(conn, &task.task_id), handler, ctx, task).await;
            llm_calls = run.llm_calls;
            staged_writes = run.staged_writes;
            silent = run.silent;
            run.result
        }
        ActivityRunner::Context(body) => {
            let ctx = activity_context(exec_id, owner, task, claim_now, max_attempts);
            let ctx = with_llm_budget(conn, exec_id, owner, ctx, claim_now)?;
            let sink = &mut row_sink(conn, &task.task_id);
            let run = run_handler(sink, body.as_ref(), ctx, task).await;
            llm_calls = run.llm_calls;
            staged_writes = run.staged_writes;
            silent = run.silent;
            run.result
        }
    };
    let elapsed = started.elapsed();
    let llm_calls = crate::llm_ledger::fill_unset_latency(llm_calls, elapsed);
    // Refuse a deep result at once, as the Postgres worker does. A timeout
    // branch below drops the result, and a deep tree drops by recursion.
    let result = autumn_harvest::payload_depth::refuse_deep_result(&task.name, result);

    // A closure body sends no heartbeat. So it is silent for its whole
    // run, and the timeout is checked when it returns.
    if matches!(
        spec.body,
        ActivityRunner::Closure(_) | ActivityRunner::Ledger(_)
    ) {
        silent = task
            .dispatch
            .heartbeat_timeout()
            .is_some_and(|timeout| elapsed > timeout);
    }
    Ok(BodyRun {
        result,
        llm_calls,
        staged_writes,
        elapsed,
        silent,
    })
}

/// Requeue `task` for attempt `attempt_num + 1`, or seal it when the retry
/// would land at or past its total deadline.
///
/// The failed attempt is already recorded. A seal records
/// `ActivityTimedOut` with `seal` as its type. Postgres records the type of
/// the timeout that failed the attempt, so a heartbeat timeout passes
/// `Heartbeat`. Returns [`Finalized::Terminal`] when it sealed the task and
/// appended the terminal event, else [`Finalized::Retried`].
#[allow(clippy::too_many_arguments)]
fn requeue_for_retry(
    conn: &Connection,
    exec_id: ExecutionId,
    task: &ClaimedTask,
    attempt_num: u32,
    now: i64,
    failure_now: i64,
    previous: &str,
    seal: TimeoutType,
) -> SqliteResult<Finalized> {
    // Retryable: bump the attempt counter and requeue with the
    // backoff of the whole stored retry policy (#1069). `attempt_num` is
    // 1-based, as `compute_retry_delay_with_seed` expects, so the first
    // retry waits `initial_interval` before jitter. The jitter seed comes
    // from the run and the activity ids, as on the Postgres worker
    // (`retry_stream_seed`). So both backends pick the same delay, and many
    // failed tasks do not retry at one time. The replayable log does not
    // record the retry (see module docs).
    //
    // The backoff counts from `failure_now`, when the body failed,
    // not from the cycle-start `now` (#1069). Postgres also computes
    // the delay after it handles the result. The cycle `now` made a
    // retry ready too early, or at once after a long body. A delayed
    // `run_at` is in the future, so `queue::next_ready_task`
    // (`run_at <= now`) skips it until the driver advances the clock.
    // The workflow blocks on the backoff (see `classify_block`) and
    // does not busy-retry.
    //
    // A ZERO delay is an immediate retry and MUST requeue at the
    // cycle-start `now`. Then this drain pass re-claims it, and the
    // retry sequence converges in one call. That covers no policy and
    // a zero-delay policy such as `RetryPolicy::fixed(n, 0ms)`. Under
    // the wall clock `failure_now >= now`, so it would push `run_at`
    // past `now`. Then `classify_block` would report `WaitingTimer`,
    // and `run_until_blocked` would return early. So `failure_now`
    // anchors only a positive backoff.
    let run_at = task.retry_policy.as_ref().map_or(now, |p| {
        let seed = autumn_harvest::policy::retry_stream_seed_from_ids(
            Some(exec_id.as_uuid()),
            Some(task.activity_id.as_uuid()),
        );
        let delay = autumn_harvest::policy::compute_retry_delay_with_seed(p, attempt_num, seed);
        let delay_ms = retry_backoff_millis(p, delay);
        if delay_ms == 0 {
            now
        } else {
            failure_now.saturating_add(delay_ms)
        }
    });
    // Enforce the total (cross-retry) schedule-to-close deadline
    // before a requeue (issue #378, #1069). A retrying activity with
    // a total deadline must not back off past it and then complete.
    // If the next attempt lands at or after the deadline, seal it
    // `ActivityTimedOut { ScheduleToClose }`. The Postgres
    // `record_schedule_to_close_activity_timeout` path does the same
    // once `now + retry_delay >= deadline`. The failed attempt is
    // already recorded. The workflow sees `HistoryMatch::TimedOut`.
    //
    // The deadline in force comes from the task row in this transaction. A
    // paused run has none, so a failed attempt in a pause retries, as the
    // Postgres retry path skips a `PAUSED` run. The resume moves the
    // deadline of the requeued row.
    let close_at = crate::pause::close_deadline(conn, &task.task_id)?.or(task.schedule_to_close_at);
    if schedule_to_close_exceeded(run_at, close_at) {
        store::append_event(
            conn,
            exec_id,
            &WorkflowEvent::ActivityTimedOut {
                activity_id: task.activity_id,
                timeout_type: seal,
            },
        )?;
        queue::finish_task(conn, &task.task_id)?;
        return Ok(Finalized::Terminal);
    }
    // The requeue order depends on the kind of retry (issue #1068):
    //
    // - IMMEDIATE (`run_at <= now`, zero delay or no policy): this
    //   pass could re-claim the task. Move it to the BACK of the
    //   ready queue (a new highest `seq`). Then
    //   `queue::next_ready_task` (`ORDER BY seq`) serves each ready
    //   sibling first. Else a low-`seq` race branch that keeps
    //   failing re-selects itself on each retry. It can exhaust its
    //   attempts and settle the race before a faster sibling runs.
    //   That biases the winner to the lowest index. The loop stays
    //   bounded, because each branch has a finite `max_attempts`.
    //   Outside a race there are no siblings, so the move is harmless.
    // - BACKOFF (`run_at > now`): the future `run_at` already keeps
    //   the task out of this pass, so its `seq` does not change.
    //
    // The new start budget counts from the later of `run_at` and the
    // failure. An immediate retry keeps the stale cycle `now` as its
    // `run_at`, so a start deadline from `run_at` could pass at once.
    let start_at = task.dispatch.restarted_start(run_at.max(failure_now));
    if run_at <= now {
        queue::requeue_task_to_back(conn, &task.task_id, attempt_num, run_at, start_at, previous)?;
    } else {
        queue::requeue_task(conn, &task.task_id, attempt_num, run_at, start_at, previous)?;
    }
    Ok(Finalized::Retried)
}

/// True iff a body's real wall-clock `elapsed` exceeded its start-to-close
/// `budget_ms` (#1069).
///
/// A `None` budget means no start-to-close timeout. A non-positive budget is
/// also unbounded. The core never emits one, and a `0` budget would time out
/// every body. The comparison is strict (`>`), so a body that ends exactly at
/// its budget completes normally.
#[must_use]
pub fn start_to_close_exceeded(elapsed: std::time::Duration, budget_ms: Option<i64>) -> bool {
    match budget_ms {
        Some(ms) if ms > 0 => elapsed.as_millis() > u128::try_from(ms).unwrap_or(u128::MAX),
        _ => false,
    }
}

/// True iff the epoch-millisecond instant `at_ms` has reached the absolute
/// total (cross-retry) `schedule_to_close` deadline (issue #378, #1069).
///
/// A `None` deadline means no total cap. A non-positive deadline also means no
/// cap. The core never emits one, and a real epoch-ms deadline is far above
/// zero.
///
/// The comparison is `>=`, as in the Postgres
/// `schedule_to_close_deadline_exceeded` contract (`now + retry_delay >= deadline`):
/// - The **pre-run** check in [`drain_ready`] passes the claim-time clock. A
///   task drained at or after its deadline times out before its body runs. The
///   Postgres scanner catches a `PENDING` row past its deadline the same way.
/// - The **retry** check in [`finalize_within_tx`] passes the `run_at` of the
///   next attempt. A retry that would land at or after the deadline is sealed,
///   not requeued. So an activity cannot keep backing off past its deadline.
#[must_use]
pub const fn schedule_to_close_exceeded(at_ms: i64, deadline_ms: Option<i64>) -> bool {
    match deadline_ms {
        Some(deadline) if deadline > 0 => at_ms >= deadline,
        _ => false,
    }
}

/// Finalize an activity that exceeded a timeout in a **single transaction**
/// (AC7).
///
/// It records the timed-out attempt in the audit log, appends the terminal
/// `ActivityTimedOut` event and marks the task `DONE`, all or nothing.
///
/// **Terminal — no requeue.** A schedule-to-start or a schedule-to-close
/// timeout is terminal on Postgres too (ADR 0005). The timeout is
/// workflow-visible (`HistoryMatch::TimedOut`). The workflow drives its own
/// timeout branch. A start-to-close or heartbeat overrun of one attempt goes
/// through [`finalize_timed_out_attempt`], which retries it.
pub fn finalize_activity_timeout(
    conn: &mut Connection,
    exec_id: ExecutionId,
    task: &ClaimedTask,
    timeout_type: TimeoutType,
) -> SqliteResult<()> {
    finalize_timeout_opened(conn, exec_id, task, timeout_type, Opening::Inline)
}

/// [`finalize_activity_timeout`], with the first steps of `opening` in the
/// same transaction.
fn finalize_timeout_opened(
    conn: &mut Connection,
    exec_id: ExecutionId,
    task: &ClaimedTask,
    timeout_type: TimeoutType,
    opening: Opening<'_>,
) -> SqliteResult<()> {
    let tx = conn.transaction()?;
    // A timeout of a lost claim writes nothing, as in
    // [`finalize_attempt`].
    if !opening.open(&tx, task)? {
        return Ok(());
    }
    finalize_timeout_within_tx(&tx, exec_id, task, timeout_type)?;
    tx.commit()?;
    Ok(())
}

/// The transactional body of [`finalize_activity_timeout`].
///
/// A caller can run it inside its own transaction to assert that the audit
/// attempt, the `ActivityTimedOut` event and the `DONE` move roll back together.
pub fn finalize_timeout_within_tx(
    conn: &Connection,
    exec_id: ExecutionId,
    task: &ClaimedTask,
    timeout_type: TimeoutType,
) -> SqliteResult<()> {
    let attempt_num = task.attempt + 1;
    // A timed-out attempt is an attempt outcome, so the audit log records it,
    // as in `finalize_within_tx`. The message names the timeout kind, so a
    // `ScheduleToClose` attempt (issue #378) is not labelled `StartToClose`.
    let timeout_reason = format!("activity exceeded its {timeout_type} timeout");
    store::record_attempt(conn, exec_id, &task.name, attempt_num, &Err(timeout_reason))?;
    store::append_event(
        conn,
        exec_id,
        &WorkflowEvent::ActivityTimedOut {
            activity_id: task.activity_id,
            timeout_type,
        },
    )?;
    queue::finish_task(conn, &task.task_id)?;
    Ok(())
}

/// The backoff of a retry in whole milliseconds.
///
/// Only a zero-delay policy gives 0, the immediate retry in the same drain
/// pass. Full jitter can cut a positive policy delay below 1 ms. That retry
/// waits 1 ms, so the run still blocks on its backoff.
fn retry_backoff_millis(
    policy: &autumn_harvest::policy::RetryPolicy,
    delay: std::time::Duration,
) -> i64 {
    let millis = i64::try_from(delay.as_millis()).unwrap_or(i64::MAX);
    if millis == 0 && !policy.initial_interval.is_zero() {
        1
    } else {
        millis
    }
}

/// Finalize a silent attempt in a **single transaction** (AC7).
///
/// An attempt that sent no heartbeat within its heartbeat timeout is a failed
/// attempt, as on Postgres. See [`finalize_timed_out_attempt`].
fn finalize_silent_attempt(
    conn: &mut Connection,
    exec_id: ExecutionId,
    task: &ClaimedTask,
    max_attempts: u32,
    clock: (i64, i64),
    opening: Opening<'_>,
) -> SqliteResult<Finalized> {
    finalize_timed_out_attempt(
        conn,
        exec_id,
        task,
        max_attempts,
        clock,
        TimeoutType::Heartbeat,
        opening,
    )
}

/// Finalize an attempt that overran a timeout in a **single transaction**
/// (AC7). ADR 0005 sets the rule of each timeout type.
///
/// A start-to-close or a heartbeat timeout fails one attempt, as on
/// Postgres. The attempt is recorded with the Postgres error
/// `timeout: <type> for <name>`. Then it retries per the retry policy:
///
/// - It retries when an attempt remains, the policy does not list the error
///   as non-retryable, and the retry lands before the total deadline. The
///   requeue keeps `heartbeat_details`, so the next attempt reads the last
///   checkpoint. It appends no event. The next attempt reads the error as
///   `previous_failure`.
/// - A retry that would land at or past the total deadline appends
///   `ActivityTimedOut { ScheduleToClose }`, as any retry does.
/// - Else it appends the terminal `ActivityTimedOut` with its own type.
///
/// A schedule-to-start or a schedule-to-close timeout is terminal. It goes
/// to [`finalize_timeout_opened`].
///
/// Returns how the attempt settled, so a caller records a retry.
fn finalize_timed_out_attempt(
    conn: &mut Connection,
    exec_id: ExecutionId,
    task: &ClaimedTask,
    max_attempts: u32,
    (now, failure_now): (i64, i64),
    timeout_type: TimeoutType,
    opening: Opening<'_>,
) -> SqliteResult<Finalized> {
    if !matches!(
        timeout_type,
        TimeoutType::StartToClose | TimeoutType::Heartbeat
    ) {
        finalize_timeout_opened(conn, exec_id, task, timeout_type, opening)?;
        return Ok(Finalized::Terminal);
    }
    let tx = conn.transaction()?;
    // A timed-out attempt of a lost claim writes nothing, as in
    // [`finalize_attempt`].
    if !opening.open(&tx, task)? {
        return Ok(Finalized::Quiet);
    }
    let error = attempt_timeout_error(&timeout_type, &task.name);
    let attempt_num = task.attempt + 1;
    store::record_attempt(&tx, exec_id, &task.name, attempt_num, &Err(error.clone()))?;
    let non_retryable = task
        .retry_policy
        .as_ref()
        .is_some_and(|p| p.is_non_retryable(None, &error));
    let settled = if attempt_num < max_attempts && !non_retryable {
        requeue_for_retry(
            &tx,
            exec_id,
            task,
            attempt_num,
            now,
            failure_now,
            &error,
            timeout_type,
        )?
    } else {
        store::append_event(
            &tx,
            exec_id,
            &WorkflowEvent::ActivityTimedOut {
                activity_id: task.activity_id,
                timeout_type,
            },
        )?;
        queue::finish_task(&tx, &task.task_id)?;
        Finalized::Terminal
    };
    tx.commit()?;
    Ok(settled)
}

/// The per-attempt budget cap of a local activity (issue #2029). It matches
/// the default `max_local_activity_start_to_close` of the Postgres worker.
pub const LOCAL_ACTIVITY_START_TO_CLOSE_CAP: std::time::Duration =
    std::time::Duration::from_secs(60);

/// One `RunLocalActivity` command that the drive runs after the cycle commits
/// (issue #2029).
pub struct LocalRun {
    /// The id of the `LocalActivityScheduled` event.
    pub activity_id: ActivityExecId,
    /// The registered activity name.
    pub name: String,
    /// The activity input.
    pub input: Value,
    /// The per-attempt budget of the call. The cap above bounds it.
    pub start_to_close: Option<std::time::Duration>,
    /// The retry policy of the call. `None` = one attempt.
    pub retry_policy: Option<RetryPolicy>,
    /// The failed attempts that history already records.
    pub failed_attempts: u32,
    /// The error of the last recorded failed attempt.
    pub last_error: Option<String>,
}

impl LocalRun {
    /// The attempt cap: the policy's `max_attempts`, or 1.
    pub fn max_attempts(&self) -> u32 {
        self.retry_policy
            .as_ref()
            .map_or(1, |p| p.max_attempts.max(1))
    }

    /// The per-attempt budget: the declared one, capped at
    /// [`LOCAL_ACTIVITY_START_TO_CLOSE_CAP`].
    pub fn budget(&self) -> std::time::Duration {
        self.start_to_close
            .map_or(LOCAL_ACTIVITY_START_TO_CLOSE_CAP, |d| {
                d.min(LOCAL_ACTIVITY_START_TO_CLOSE_CAP)
            })
    }
}

/// Run attempt `attempt` of a local activity, inline (issue #2029).
///
/// A closure body gets no context. An `#[activity]` body gets the local
/// context that the Postgres worker builds. A panic becomes the retryable
/// `HandlerPanic` failure. An `#[activity]` body that runs past its budget is
/// dropped under a Tokio runtime. A closure body cannot be stopped, so its
/// budget is checked after it returns. As on Postgres, the result has no
/// size cap here. The history byte cap still bounds it.
///
/// It also returns the LLM calls of the attempt (issue #2275). A failure
/// returns none. `now_ms` is the clock of the runtime, which a ledger body
/// gets (issue #2272). `queue` is the queue of the run. A local activity
/// runs on the workflow task of its run, so its panic counter names that
/// queue, as on Postgres.
#[allow(clippy::too_many_arguments)]
pub async fn run_local_attempt(
    exec_id: ExecutionId,
    owner: &RunOwner<'_>,
    spec: &ActivitySpec,
    run: &LocalRun,
    attempt: u32,
    previous_failure: Option<String>,
    deadline_left: Option<std::time::Duration>,
    (now_ms, queue): (i64, &str),
) -> (Result<Value, String>, Vec<LlmCall>, Option<StagedWrites>) {
    // The workflow deadline bounds the attempt too (issue #2029).
    let budget = deadline_left.map_or_else(|| run.budget(), |left| run.budget().min(left));
    let started = std::time::Instant::now();
    let mut llm_calls = Vec::new();
    let mut staged_writes = None;
    let result = match &spec.body {
        ActivityRunner::Closure(body) => {
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| body(run.input.clone())))
                .unwrap_or_else(|payload| {
                    Err(handler_panic_activity_envelope(
                        autumn_harvest::error::panic_message(payload),
                    ))
                })
        }
        ActivityRunner::Ledger(body) => {
            let (result, calls) = run_ledger_body(body, &run.input, now_ms);
            llm_calls = calls;
            result
        }
        ActivityRunner::Handler(_) | ActivityRunner::Context(_) => {
            let identity = ActivityIdentity::new(
                exec_id,
                owner.workflow_id,
                owner.workflow_type,
                run.name.clone(),
                run.activity_id,
            );
            let deadline = jiff::SignedDuration::try_from(budget)
                .ok()
                .and_then(|span| Timestamp::now().checked_add(span).ok());
            let ctx = ActivityContext::new_embedded_local(owner.state.clone(), identity)
                .with_context_headers(std::sync::Arc::new(owner.context_headers.clone()))
                .with_attempt(attempt)
                .with_max_attempts(run.max_attempts())
                .with_deadline(deadline)
                .with_previous_failure(previous_failure)
                .with_write_ledger(owner.write_ledger.cloned())
                .with_metrics(std::sync::Arc::clone(owner.metrics));
            let ctx = match &owner.progress {
                Some(sink) => ctx.with_progress_sink(std::sync::Arc::clone(sink)),
                None => ctx,
            };
            let body = run_local_handler(&spec.body, &ctx, run.input.clone());
            let Some(result) = within_budget(body, budget).await else {
                return (Err(local_timeout_error(run, budget)), Vec::new(), None);
            };
            llm_calls = ctx.llm_calls();
            staged_writes = ctx.take_staged_writes();
            result
        }
    };
    // A contained panic counts once for each attempt, as the Postgres local
    // activity path counts it.
    emit_activity_panic(owner.metrics.as_ref(), &run.name, queue, &result);
    // Refuse a deep result at once, as the Postgres worker does. The budget
    // branch below drops the result, and a deep tree drops by recursion.
    let result = autumn_harvest::payload_depth::refuse_deep_result(&run.name, result);
    let elapsed = started.elapsed();
    if elapsed > budget {
        return (Err(local_timeout_error(run, budget)), Vec::new(), None);
    }
    if result.is_err() {
        llm_calls.clear();
        staged_writes = None;
    }
    (
        result,
        crate::llm_ledger::fill_unset_latency(llm_calls, elapsed),
        staged_writes,
    )
}

/// Append the events of one local attempt (issue #2275).
///
/// A `LocalActivityCompleted` event also writes `llm_calls` to the cost
/// ledger, keyed by its `seq`, and `staged_writes` to the write ledger. Call
/// it in the transaction that holds the attempt, so the rows commit with the
/// event.
///
/// # Errors
///
/// Returns a persistence error if an append or an insert fails.
pub fn append_local_events(
    conn: &Connection,
    exec_id: ExecutionId,
    events: &[WorkflowEvent],
    activity_name: &str,
    llm_calls: &[LlmCall],
    staged_writes: Option<&StagedWrites>,
    recorded_at_ms: i64,
) -> SqliteResult<()> {
    for event in events {
        let seq = store::append_event_seq(conn, exec_id, event)?;
        if matches!(event, WorkflowEvent::LocalActivityCompleted { .. }) {
            crate::llm_ledger::insert_rows(
                conn,
                exec_id,
                seq,
                activity_name,
                llm_calls,
                recorded_at_ms,
            )?;
            // The write ledger rows commit with the event (issue #3073).
            if let Some(staged) = staged_writes {
                crate::write_ledger::insert_staged(conn, staged.clone())?;
            }
        }
    }
    Ok(())
}

/// The Postgres error text of a local attempt that ran past `budget`.
pub fn local_timeout_error(run: &LocalRun, budget: std::time::Duration) -> String {
    format!("local activity '{}' timed out after {budget:?}", run.name)
}

/// Await `body` for at most `budget`. Returns `None` at the budget, and the
/// body is dropped, as on Postgres (issue #2029).
///
/// The timer is Tokio's. The drive may run on another runtime, or on a Tokio
/// runtime with no timer. The body then runs to its end, and the caller
/// checks the budget after it returns.
pub async fn within_budget<F>(body: F, budget: std::time::Duration) -> Option<F::Output>
where
    F: std::future::Future,
{
    let sleep = tokio::runtime::Handle::try_current()
        .ok()
        .and_then(|_| std::panic::catch_unwind(|| tokio::time::sleep(budget)).ok());
    let Some(sleep) = sleep else {
        return Some(body.await);
    };
    let mut body = std::pin::pin!(body);
    let mut sleep = std::pin::pin!(sleep);
    std::future::poll_fn(|cx| {
        if let Poll::Ready(output) = body.as_mut().poll(cx) {
            return Poll::Ready(Some(output));
        }
        sleep.as_mut().poll(cx).map(|()| None)
    })
    .await
}

/// Await one local `#[activity]` handler, and contain a panic in the call
/// or in a poll (issue #2029).
async fn run_local_handler(
    runner: &ActivityRunner,
    ctx: &ActivityContext,
    input: Value,
) -> Result<Value, String> {
    let panicked = |payload| {
        Err(handler_panic_activity_envelope(
            autumn_harvest::error::panic_message(payload),
        ))
    };
    let handler: &ContextFn = match runner {
        ActivityRunner::Handler(handler) => handler,
        ActivityRunner::Context(body) => body.as_ref(),
        // The caller runs a closure body inline, so it never reaches here.
        ActivityRunner::Closure(_) | ActivityRunner::Ledger(_) => {
            return Err("a closure activity has no async handler".to_owned());
        }
    };
    let call = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| handler(ctx, input)));
    let mut body = match call {
        Ok(body) => body,
        Err(payload) => return panicked(payload),
    };
    std::future::poll_fn(move |cx| {
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| body.as_mut().poll(cx)))
            .unwrap_or_else(|payload| Poll::Ready(panicked(payload)))
    })
    .await
}

/// The events of one local attempt, and the backoff before the next one
/// (issue #2029). `None` means the activity is done.
///
/// A failure appends `LocalActivityFailed`. A terminal failure also appends
/// `LocalActivityExhausted`, the marker that ends the activity on replay.
/// The stored error is the typed message, or the raw string, as on Postgres.
pub fn local_attempt_events(
    exec_id: ExecutionId,
    run: &LocalRun,
    attempt: u32,
    result: Result<Value, String>,
) -> (Vec<WorkflowEvent>, Option<std::time::Duration>) {
    let activity_id = run.activity_id;
    let error = match autumn_harvest::payload_depth::refuse_deep_result(&run.name, result) {
        Ok(output) => {
            return (
                vec![WorkflowEvent::LocalActivityCompleted {
                    activity_id,
                    output,
                }],
                None,
            );
        }
        Err(error) => error,
    };
    let typed = autumn_harvest::failure::parse_typed_payload(&error);
    let non_retryable = typed.as_ref().is_some_and(|f| f.non_retryable)
        || run.retry_policy.as_ref().is_some_and(|p| {
            p.is_non_retryable(typed.as_ref().map(|f| f.error_type.as_str()), &error)
        });
    // A positive `retry_after` hint wins over the policy, within the Postgres
    // ceiling.
    let hint = autumn_harvest::policy::resolve_retry_after_hint(
        typed.as_ref().and_then(|f| f.retry_after),
        DEFAULT_RETRY_AFTER_CEILING,
    );
    let message = typed.map_or(error, |f| f.message);
    if non_retryable || attempt >= run.max_attempts() {
        let failed = WorkflowEvent::LocalActivityFailed {
            activity_id,
            error: message.clone(),
            attempt,
            retry_delay_ms: None,
        };
        let exhausted = WorkflowEvent::LocalActivityExhausted {
            activity_id,
            error: message,
            attempt,
        };
        return (vec![failed, exhausted], None);
    }
    let seed = local_retry_seed(exec_id, activity_id);
    let delay = hint
        .or_else(|| {
            run.retry_policy
                .as_ref()
                .and_then(|p| p.next_delay_with_seed(attempt, seed))
        })
        .unwrap_or_default();
    // The event keeps the resolved backoff, as on Postgres. A zero backoff
    // keeps none.
    let failed = WorkflowEvent::LocalActivityFailed {
        activity_id,
        error: message,
        attempt,
        retry_delay_ms: (!delay.is_zero())
            .then(|| u64::try_from(delay.as_millis()).unwrap_or(u64::MAX)),
    };
    (vec![failed], Some(delay))
}

/// The jitter seed of a local retry. It differs per activity of one run.
///
/// It is the FNV-1a mix of the Postgres worker, so both backends pick the
/// same backoff.
fn local_retry_seed(exec_id: ExecutionId, activity_id: ActivityExecId) -> u64 {
    const PRIME: u64 = 0x1000_0000_01b3;
    let mut seed = 0xcbf2_9ce4_8422_2325_u64;
    for id in [exec_id.as_uuid().as_u128(), activity_id.as_uuid().as_u128()] {
        let raw = id.to_le_bytes();
        for half in [&raw[..8], &raw[8..]] {
            seed ^= u64::from_le_bytes(half.try_into().unwrap_or([0; 8]));
            seed = seed.wrapping_mul(PRIME);
        }
    }
    seed
}

/// Fire one due timer atomically.
///
/// It appends `TimerFired` and marks the timer row `fired` in one transaction.
/// A crash between the two would re-fire the timer on restart and leave a
/// stray non-lifecycle `TimerFired` in history.
pub fn fire_timer(conn: &mut Connection, exec_id: ExecutionId, timer_id: &str) -> SqliteResult<()> {
    let tx = conn.transaction()?;
    fire_timer_within_tx(&tx, exec_id, timer_id)?;
    tx.commit()?;
    Ok(())
}

/// The transactional body of [`fire_timer`].
///
/// The timer-fire atomicity test calls it, then *drops the transaction*. That
/// proves both writes roll back together, so a crash cannot double-fire.
pub fn fire_timer_within_tx(
    conn: &Connection,
    exec_id: ExecutionId,
    timer_id: &str,
) -> SqliteResult<()> {
    // An external activity deadline writes its timeout, not `TimerFired`.
    if timer_id.starts_with(crate::external_task::DEADLINE_TIMER_PREFIX) {
        return crate::external_task::fire_deadline(conn, exec_id, timer_id);
    }
    store::append_event(
        conn,
        exec_id,
        &WorkflowEvent::TimerFired {
            timer_id: TimerId::new(timer_id.to_string()),
        },
    )?;
    queue::mark_timer_fired(conn, exec_id, timer_id)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use autumn_harvest::ActivityExecId;
    use autumn_harvest::policy::RetryPolicy;
    use rusqlite::Connection;

    use autumn_harvest::ExecutionId;

    use std::collections::HashMap;
    use std::time::Duration;

    use super::{
        ClaimSync, IngestBudget, LocalRun, SignalIngest, attempt_deadline,
        commands_open_activity_race, drain_ready, finalize_within_tx, fire_timer,
        fire_timer_within_tx, handler_panic_activity_envelope, history_has_unsettled_activity_race,
        local_attempt_events, payload_too_large_activity_envelope, schedule_to_close_exceeded,
        signal_timeout_name, silent_between, start_to_close_exceeded,
    };
    use crate::pause::CloseDeadline;
    use crate::queue::{self, ClaimedTask};
    use crate::runtime::ActivitySpec;
    use crate::{schema, store};

    #[test]
    fn a_jittered_zero_backoff_of_a_positive_policy_waits_one_millisecond() {
        let positive = RetryPolicy::fixed(3, Duration::from_secs(2));
        assert_eq!(super::retry_backoff_millis(&positive, Duration::ZERO), 1);
        assert_eq!(
            super::retry_backoff_millis(&positive, Duration::from_micros(900)),
            1
        );
        assert_eq!(
            super::retry_backoff_millis(&positive, Duration::from_millis(7)),
            7
        );
        let immediate = RetryPolicy::fixed(3, Duration::ZERO);
        assert_eq!(super::retry_backoff_millis(&immediate, Duration::ZERO), 0);
    }

    /// A `PENDING`, claimable activity task with `scheduled_at == run_at == 0`,
    /// the raw seed for [`drain_ready`] tests. [`seed_running_task`] instead
    /// flips the row to `RUNNING` and builds a `ClaimedTask` by hand.
    fn seed_pending_activity(conn: &Connection, exec: ExecutionId, name: &str) {
        // The task is UNFROZEN. `drain_ready` claims it, freezes the defaults
        // (with `schedule_to_close_at`) from the registered spec, runs the body
        // and finalizes. So a finalize-time recheck runs the real path end to end.
        queue::enqueue_activity(
            conn,
            exec,
            ActivityExecId::new(),
            name,
            &serde_json::json!({}),
            "default",
            0,
            None,
            None,
            None,
            None,
            false,
        )
        .unwrap();
    }

    /// An `ActivitySpec` with a total (cross-retry) `schedule_to_close` of
    /// `deadline_ms`. It sets the `pub(crate)` field that `register_activity`
    /// fills from the info, because [`ActivitySpec::new`] leaves it `None`.
    fn spec_with_schedule_to_close(
        deadline_ms: u64,
        body: impl Fn(serde_json::Value) -> Result<serde_json::Value, String> + Send + Sync + 'static,
    ) -> ActivitySpec {
        let mut spec = ActivitySpec::new(1, body);
        spec.schedule_to_close = Some(Duration::from_millis(deadline_ms));
        spec
    }

    /// A clock seam that returns `before` on the FIRST read and `after` on
    /// each later read.
    ///
    /// The pre-run `schedule_to_close` check also reads the clock (#1069). So
    /// one constant past the deadline would seal the activity before its body
    /// runs, which the pre-run test covers. These backstop tests model a
    /// deadline that elapses WHILE the body runs. The pre-run read sees
    /// `before`, below the deadline, so the body runs. The finalize recheck
    /// sees `after`, at or past the deadline, and seals it.
    fn advancing_finalize_clock(before: i64, after: i64) -> impl Fn() -> i64 + Send + Sync {
        let reads = std::sync::atomic::AtomicUsize::new(0);
        move || {
            if reads.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
                before
            } else {
                after
            }
        }
    }

    /// The requeue `run_at` (epoch-ms) of one task after one retryable failure.
    /// The finalize gets a distinct cycle-start `now`, a `failure_now` and the
    /// retry `policy`. Asserts that the failure was a retry, not a terminal.
    fn requeued_run_at(policy: Option<RetryPolicy>, now: i64, failure_now: i64) -> i64 {
        let mut conn = open();
        let exec = ExecutionId::new();
        store::insert_execution(
            &conn,
            exec,
            "wf",
            &exec.to_string(),
            &serde_json::json!(null),
        )
        .unwrap();
        let mut task = seed_running_task(&conn, exec, "act");
        task.retry_policy = policy;
        let tx = conn.transaction().unwrap();
        let produced = finalize_within_tx(
            &tx,
            exec,
            &task,
            3,
            now,
            failure_now,
            Err("boom".into()),
            &[],
        )
        .unwrap();
        tx.commit().unwrap();
        assert!(!produced, "a retryable failure requeues (not terminal)");
        conn.query_row(
            "SELECT run_at FROM harvest_tasks WHERE task_id = ?1",
            [&task.task_id],
            |r| r.get(0),
        )
        .unwrap()
    }

    fn open() -> Connection {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(schema::SCHEMA).unwrap();
        crate::codec::install_identity(&conn).unwrap();
        conn
    }

    /// The state the drain tests pass. It is empty.
    static TEST_STATE: std::sync::LazyLock<autumn_harvest::context::SharedState> =
        std::sync::LazyLock::new(autumn_harvest::context::empty_shared_state);

    /// The labels and the context headers the drain tests pass. There are none.
    static TEST_CODECS: std::sync::LazyLock<autumn_harvest::payload_codec::PayloadCodecs> =
        std::sync::LazyLock::new(autumn_harvest::payload_codec::PayloadCodecs::default);
    static TEST_LABELS: std::sync::LazyLock<HashMap<String, String>> =
        std::sync::LazyLock::new(HashMap::new);

    /// The breakers the drain tests pass. None tracks an activity.
    static TEST_BREAKERS: std::sync::LazyLock<super::CircuitBreakerRegistry> =
        std::sync::LazyLock::new(super::CircuitBreakerRegistry::empty);

    /// The recorder the drain tests pass. It drops each sample.
    static TEST_METRICS: std::sync::LazyLock<
        std::sync::Arc<dyn autumn_harvest::telemetry::MetricsRecorder>,
    > = std::sync::LazyLock::new(|| std::sync::Arc::new(autumn_harvest::telemetry::NoOpMetrics));

    /// The run-default cache the drain tests pass. It holds no override.
    static TEST_RUN_DEFAULTS: std::sync::LazyLock<autumn_harvest::run_defaults::RunDefaultsCache> =
        std::sync::LazyLock::new(autumn_harvest::run_defaults::RunDefaultsCache::new);

    /// The owner the drain tests pass. Their closure bodies never read it.
    fn test_owner() -> super::RunOwner<'static> {
        super::RunOwner {
            workflow_id: "wf-test",
            workflow_type: "test_workflow",
            tenant: None,
            context_headers: &TEST_LABELS,
            state: &TEST_STATE,
            codecs: &TEST_CODECS,
            sessions: crate::session::SessionHost {
                worker_id: "worker-test",
                max_sessions: u32::MAX,
            },
            quota: None,
            labels: &TEST_LABELS,
            breakers: &TEST_BREAKERS,
            cost_hold: None,
            result_store: None,
            metrics: &TEST_METRICS,
            activity_defaults: &TEST_RUN_DEFAULTS,
            served_queues: None,
            worker_build: "",
            task_outcomes: None,
            shard_label: 0,
            fairness_key: None,
            write_ledger: None,
            progress: None,
        }
    }

    fn seed_running_task(conn: &Connection, exec: ExecutionId, name: &str) -> ClaimedTask {
        let act = ActivityExecId::new();
        queue::enqueue_activity(
            conn,
            exec,
            act,
            name,
            &serde_json::json!({}),
            "default",
            0,
            None,
            None,
            None,
            None,
            false,
        )
        .unwrap();
        conn.execute("UPDATE harvest_tasks SET state = 'RUNNING'", [])
            .unwrap();
        let task_id: String = conn
            .query_row("SELECT task_id FROM harvest_tasks", [], |r| r.get(0))
            .unwrap();
        // These tests call the finalize directly and skip the claim SELECT.
        // The freeze-or-read step lives in `drain_ready`, so `defaults_frozen`
        // does not matter here and stays `false`.
        ClaimedTask {
            task_id,
            activity_id: act,
            name: name.to_string(),
            input: serde_json::json!({}),
            attempt: 0,
            max_attempts: None,
            retry_policy: None,
            start_to_close_ms: None,
            scheduled_at: 0,
            schedule_to_close_at: None,
            defaults_frozen: false,
            queue: "default".to_string(),
            heartbeat_details: None,
            last_error: None,
            session_id: None,
            session_worker_id: None,
            schedule_to_start_at: None,
            reclaims: 0,
            start_credit_ms: 0,
            close_credit_ms: 0,
            dispatch: crate::dispatch::TaskDispatch::default(),
            held: false,
            result_writer: false,
        }
    }

    // AC7: the terminal finalize is atomic. A rollback keeps NEITHER the
    // ActivityCompleted event nor the DONE move, so the task stays RUNNING
    // and orphan reclaim can re-run it.
    #[test]
    fn finalize_rolls_back_terminal_event_and_task_transition_together() {
        let mut conn = open();
        let exec = ExecutionId::new();
        store::insert_execution(
            &conn,
            exec,
            "wf",
            &exec.to_string(),
            &serde_json::json!(null),
        )
        .unwrap();
        let task = seed_running_task(&conn, exec, "act");

        {
            let tx = conn.transaction().unwrap();
            finalize_within_tx(
                &tx,
                exec,
                &task,
                1,
                0,
                0,
                Ok(serde_json::json!("done")),
                &[],
            )
            .unwrap();
            // Drop `tx` WITHOUT commit → rollback.
        }

        assert!(
            store::load_history(&conn, exec).unwrap().is_empty(),
            "no ActivityCompleted must survive a rolled-back finalize"
        );
        assert_eq!(
            queue::task_state(&conn, &task.task_id).unwrap().as_deref(),
            Some("RUNNING"),
            "task must stay RUNNING after a rolled-back finalize"
        );
    }

    /// A run with one `RUNNING` task of `act`, whose stored total deadline
    /// is the epoch millisecond 1000. The run state is `state`.
    fn run_with_deadline(conn: &Connection, state: &str) -> (ExecutionId, ClaimedTask) {
        let exec = ExecutionId::new();
        store::insert_execution(
            conn,
            exec,
            "wf",
            &exec.to_string(),
            &serde_json::json!(null),
        )
        .unwrap();
        let mut task = seed_running_task(conn, exec, "act");
        task.schedule_to_close_at = Some(1_000);
        conn.execute("UPDATE harvest_tasks SET schedule_to_close_at = 1000", [])
            .unwrap();
        conn.execute("UPDATE harvest_executions SET state = ?1", [state])
            .unwrap();
        (exec, task)
    }

    /// The total deadline in force is the stored deadline of a live run,
    /// and none in a pause. A task id with no row has no answer.
    #[test]
    fn the_total_deadline_in_force_follows_the_pause() {
        let conn = open();
        let (_, task) = run_with_deadline(&conn, "RUNNING");
        assert_eq!(
            crate::pause::close_deadline(&conn, &task.task_id).unwrap(),
            CloseDeadline::Stored(Some(1_000))
        );
        conn.execute("UPDATE harvest_executions SET state = 'PAUSED'", [])
            .unwrap();
        assert_eq!(
            crate::pause::close_deadline(&conn, &task.task_id).unwrap(),
            CloseDeadline::Paused
        );
        assert_eq!(
            crate::pause::close_deadline(&conn, "absent").unwrap(),
            CloseDeadline::NoTask
        );
    }

    /// The retry check that the inline, the session and the remote
    /// finalize share reads the total deadline in force. A failed attempt
    /// of a paused run past its deadline retries. A live run seals it.
    /// Twin of `activity_timeout_retry_tests::paused_execution_retries_past_the_deadline`.
    #[test]
    fn a_failed_attempt_of_a_paused_run_retries_past_its_total_deadline() {
        for (state, retried) in [("PAUSED", true), ("RUNNING", false)] {
            let mut conn = open();
            let (exec, task) = run_with_deadline(&conn, state);
            let tx = conn.transaction().unwrap();
            let produced =
                finalize_within_tx(&tx, exec, &task, 3, 2_000, 2_000, Err("boom".into()), &[])
                    .unwrap();
            tx.commit().unwrap();
            assert_eq!(produced, !retried, "{state}");
            let expected = if retried { "PENDING" } else { "DONE" };
            assert_eq!(
                queue::task_state(&conn, &task.task_id).unwrap().as_deref(),
                Some(expected),
                "{state}"
            );
        }
    }

    // AC7: a commit keeps both, a terminal-only history and a DONE task row.
    #[test]
    fn finalize_commits_terminal_event_and_done_together() {
        let mut conn = open();
        let exec = ExecutionId::new();
        store::insert_execution(
            &conn,
            exec,
            "wf",
            &exec.to_string(),
            &serde_json::json!(null),
        )
        .unwrap();
        let task = seed_running_task(&conn, exec, "act");

        {
            let tx = conn.transaction().unwrap();
            finalize_within_tx(
                &tx,
                exec,
                &task,
                1,
                0,
                0,
                Ok(serde_json::json!("done")),
                &[],
            )
            .unwrap();
            tx.commit().unwrap();
        }

        let history = store::load_history(&conn, exec).unwrap();
        assert_eq!(history.len(), 1, "exactly one terminal event");
        assert!(matches!(
            history[0],
            autumn_harvest::WorkflowEvent::ActivityCompleted { .. }
        ));
        assert_eq!(
            queue::task_state(&conn, &task.task_id).unwrap().as_deref(),
            Some("DONE")
        );
    }

    // A retryable failure requeues with no terminal event and records the
    // attempt, in the same finalize transaction.
    #[test]
    fn finalize_retryable_failure_requeues_without_terminal_event() {
        let mut conn = open();
        let exec = ExecutionId::new();
        store::insert_execution(
            &conn,
            exec,
            "wf",
            &exec.to_string(),
            &serde_json::json!(null),
        )
        .unwrap();
        let task = seed_running_task(&conn, exec, "act");

        let produced = super::finalize_activity_result(
            &mut conn,
            exec,
            &task,
            3,
            0,
            0,
            Err("boom".into()),
            &[],
            None,
        )
        .unwrap();

        assert!(!produced, "a retry is not workflow-visible progress");
        assert!(
            store::load_history(&conn, exec).unwrap().is_empty(),
            "a retryable failure must NOT reach the replayable log"
        );
        assert_eq!(
            queue::task_state(&conn, &task.task_id).unwrap().as_deref(),
            Some("PENDING"),
            "a retryable failure requeues the task"
        );
        assert_eq!(store::load_attempts(&conn, exec, "act").unwrap().len(), 1);
    }

    fn two_calls() -> Vec<autumn_harvest::llm_ledger::LlmCall> {
        vec![
            autumn_harvest::llm_ledger::LlmCall::new("m-1", 10, 2).with_cost_usd_micros(30),
            autumn_harvest::llm_ledger::LlmCall::new("m-1", 12, 4),
        ]
    }

    fn seeded(conn: &Connection) -> (ExecutionId, ClaimedTask) {
        let exec = ExecutionId::new();
        store::insert_execution(
            conn,
            exec,
            "wf",
            &exec.to_string(),
            &serde_json::json!(null),
        )
        .unwrap();
        let task = seed_running_task(conn, exec, "think");
        (exec, task)
    }

    // Issue #2275: the ledger rows commit with the completion event, keyed by
    // its `seq`. A rolled-back finalize leaves no row, so a re-run counts once.
    #[test]
    fn a_completion_writes_its_ledger_rows_in_the_finalize_transaction() {
        let mut conn = open();
        let (exec, task) = seeded(&conn);
        {
            let tx = conn.transaction().unwrap();
            let done = Ok(serde_json::json!("done"));
            finalize_within_tx(&tx, exec, &task, 1, 0, 7, done, &two_calls()).unwrap();
        }
        assert_eq!(
            crate::llm_ledger::rows_of(&conn, exec).unwrap(),
            Vec::new(),
            "a rolled-back finalize writes no ledger row"
        );

        let done = Ok(serde_json::json!("done"));
        assert!(
            super::finalize_activity_result(
                &mut conn,
                exec,
                &task,
                1,
                0,
                7,
                done,
                &two_calls(),
                None
            )
            .unwrap()
        );
        let rows = crate::llm_ledger::rows_of(&conn, exec).unwrap();
        assert_eq!(rows.len(), 2, "{rows:?}");
        assert_eq!((rows[0].event_seq, rows[0].call_index), (0, 0));
        assert_eq!((rows[1].event_seq, rows[1].call_index), (0, 1));
        assert_eq!(rows[0].activity_name, "think");
        assert_eq!(rows[0].cost_usd_micros, Some(30));
        assert_eq!(rows[1].input_tokens, 12);
        assert_eq!(rows[0].recorded_at.as_millisecond(), 7);
        assert!(matches!(
            store::load_history(&conn, exec).unwrap()[..],
            [autumn_harvest::WorkflowEvent::ActivityCompleted { .. }]
        ));
    }

    // Issue #2275: only a completion writes rows, as on Postgres. A retryable
    // failure, a terminal failure and an oversized result write none.
    #[test]
    fn a_failed_attempt_writes_no_ledger_row() {
        let mut conn = open();
        let (exec, task) = seeded(&conn);
        let retried = super::finalize_activity_result(
            &mut conn,
            exec,
            &task,
            3,
            0,
            0,
            Err("boom".into()),
            &two_calls(),
            None,
        )
        .unwrap();
        assert!(!retried, "the first failure retries");
        // The retry is claimed again at its next attempt.
        conn.execute("UPDATE harvest_tasks SET state = 'RUNNING'", [])
            .unwrap();
        let task = ClaimedTask { attempt: 1, ..task };
        let terminal = super::finalize_activity_result(
            &mut conn,
            exec,
            &task,
            1,
            0,
            0,
            Err("boom".into()),
            &two_calls(),
            None,
        )
        .unwrap();
        assert!(terminal, "the last failure ends the activity");
        assert_eq!(crate::llm_ledger::rows_of(&conn, exec).unwrap(), Vec::new());

        // A fresh file: the seed claims the first task row of the file.
        let mut conn = open();
        let (exec, task) = seeded(&conn);
        let cap =
            usize::try_from(autumn_harvest::builder::DEFAULT_MAX_ACTIVITY_RESULT_BYTES).unwrap();
        let oversized = Ok(serde_json::json!("x".repeat(cap + 1)));
        super::finalize_activity_result(
            &mut conn,
            exec,
            &task,
            1,
            0,
            0,
            oversized,
            &two_calls(),
            None,
        )
        .unwrap();
        assert!(matches!(
            store::load_history(&conn, exec).unwrap()[..],
            [autumn_harvest::WorkflowEvent::ActivityFailed { .. }]
        ));
        assert_eq!(crate::llm_ledger::rows_of(&conn, exec).unwrap(), Vec::new());
    }

    // A due timer fire is atomic on commit: the TimerFired event and the `fired`
    // flag land together.
    #[test]
    fn timer_fire_commits_event_and_flag_together() {
        let mut conn = open();
        let exec = ExecutionId::new();
        store::insert_execution(
            &conn,
            exec,
            "wf",
            &exec.to_string(),
            &serde_json::json!(null),
        )
        .unwrap();
        queue::enqueue_timer(&conn, exec, "t1", 0).unwrap();

        fire_timer(&mut conn, exec, "t1").unwrap();

        let history = store::load_history(&conn, exec).unwrap();
        assert_eq!(history.len(), 1);
        assert!(matches!(
            history[0],
            autumn_harvest::WorkflowEvent::TimerFired { .. }
        ));
        assert!(
            !queue::has_unfired_timer(&conn, exec).unwrap(),
            "the fired timer must be marked"
        );
    }

    // Timer-fire atomicity: a crash between the TimerFired append and the
    // `fired` flag rolls BOTH back. The timer stays unfired, so it cannot
    // double-fire, and no stray non-lifecycle TimerFired event survives.
    #[test]
    fn timer_fire_rolls_back_event_and_flag_together() {
        let mut conn = open();
        let exec = ExecutionId::new();
        store::insert_execution(
            &conn,
            exec,
            "wf",
            &exec.to_string(),
            &serde_json::json!(null),
        )
        .unwrap();
        queue::enqueue_timer(&conn, exec, "t1", 0).unwrap();

        {
            let tx = conn.transaction().unwrap();
            fire_timer_within_tx(&tx, exec, "t1").unwrap();
            // Drop `tx` WITHOUT commit → rollback (a simulated crash).
        }

        assert!(
            store::load_history(&conn, exec).unwrap().is_empty(),
            "no stray TimerFired event may survive a rolled-back fire"
        );
        assert!(
            queue::has_unfired_timer(&conn, exec).unwrap(),
            "the timer must remain unfired (no double-fire)"
        );
    }

    // The start-to-close budget predicate (#1069). A `None` or non-positive
    // budget is unbounded. Only a body that STRICTLY exceeds a positive budget
    // is over, so a body that ends exactly at its budget completes normally.
    #[test]
    fn start_to_close_exceeded_truth_table() {
        // No budget → never exceeded.
        assert!(!start_to_close_exceeded(Duration::from_secs(10), None));
        assert!(!start_to_close_exceeded(Duration::from_millis(5), Some(10)));
        // Exactly at budget → NOT exceeded (strict `>`).
        assert!(!start_to_close_exceeded(
            Duration::from_millis(10),
            Some(10)
        ));
        assert!(start_to_close_exceeded(Duration::from_millis(11), Some(10)));
        assert!(start_to_close_exceeded(Duration::from_secs(40), Some(1)));
        // A non-positive budget is unbounded. The core never emits `<= 0`.
        assert!(!start_to_close_exceeded(Duration::from_secs(10), Some(0)));
        assert!(!start_to_close_exceeded(Duration::from_secs(10), Some(-5)));
    }

    // Issue #2024: the deadline is the earlier clock, a non-positive budget is
    // unbounded, and the span is anchored on the real clock.
    #[test]
    fn attempt_deadline_takes_the_earlier_clock_on_the_real_clock() {
        // The deadline lies `want` seconds after the real clock, give or take
        // the time the test itself takes.
        let near = |at: Option<jiff::Timestamp>, want: i64| {
            let secs = (at.expect("a bounded attempt") - jiff::Timestamp::now()).as_secs();
            assert!((want - 2..=want).contains(&secs), "{secs}s, want {want}s");
        };
        // A simulated claim at epoch 0 still gives a deadline about 60s away.
        near(attempt_deadline(0, Some(60_000), None), 60);
        near(attempt_deadline(0, Some(60_000), Some(30_000)), 30);
        near(attempt_deadline(0, Some(60_000), Some(90_000)), 60);
        near(attempt_deadline(0, None, Some(90_000)), 90);
        assert_eq!(attempt_deadline(0, Some(0), None), None);
        assert_eq!(attempt_deadline(0, Some(-5), None), None);
        assert_eq!(attempt_deadline(0, None, None), None);
    }

    // The total (cross-retry) schedule-to-close deadline predicate (issue #378,
    // #1069). A `None` or non-positive deadline means no total cap. The
    // comparison is `>=`, as in the Postgres `schedule_to_close_deadline_exceeded`
    // contract. Both the pre-run check and the retry check use it.
    #[test]
    fn schedule_to_close_exceeded_truth_table() {
        // No total deadline → never exceeded.
        assert!(!schedule_to_close_exceeded(1_000, None));
        assert!(!schedule_to_close_exceeded(999, Some(1_000)));
        // Exactly AT the deadline → exceeded (`>=`, matching Postgres
        // `now + retry_delay >= deadline`).
        assert!(schedule_to_close_exceeded(1_000, Some(1_000)));
        // Past the deadline (e.g. a retry whose next attempt lands 30s out).
        assert!(schedule_to_close_exceeded(31_000, Some(1_000)));
        // A non-positive deadline means no cap. A real epoch-ms deadline is far
        // above zero.
        assert!(!schedule_to_close_exceeded(1_000, Some(0)));
        assert!(!schedule_to_close_exceeded(1_000, Some(-5)));
    }

    // The parser reads the signal name only from a
    // `__signal_timeout:{seq}:{name}` race timer (#1069). A name can contain a colon.
    // An unrelated durable timer has no signal name.
    #[test]
    fn signal_timeout_name_matches_only_a_race_deadline_timer() {
        assert_eq!(signal_timeout_name("__signal_timeout:0:go"), Some("go"));
        assert_eq!(
            signal_timeout_name("__signal_timeout:7:approval"),
            Some("approval")
        );
        // A signal name that contains ':' still parses (`split_once`, not a
        // suffix or `LIKE` match).
        assert_eq!(
            signal_timeout_name("__signal_timeout:3:ns:go"),
            Some("ns:go")
        );
        // A deadline timer for a DIFFERENT name never matches THIS signal.
        assert_ne!(signal_timeout_name("__signal_timeout:0:other"), Some("go"));
        // An UNRELATED durable timer (`join!(wait_for_signal("go"), timer("t", 5))`)
        // is never a race deadline timer.
        assert_eq!(signal_timeout_name("t"), None);
        assert_eq!(signal_timeout_name("heartbeat"), None);
        // A look-alike of the prefix does not match.
        assert_eq!(signal_timeout_name("__signal_timeout_go"), None);
    }

    // The signal ingest moves ONLY the raced `__signal_timeout:{seq}:{name}`
    // deadline timer ahead of the signal (#1069). An UNRELATED due timer, such
    // as a `join!`ed `ctx.timer("t", 5)`, stays unfired here. A `TimerFired(t)`
    // before `SignalReceived(go)` would wedge the core `match_signal` replay,
    // which does not skip an interleaved `TimerFired`. The ordinary
    // `drain_ready` pass fires `t` AFTER the signal.
    //
    // The test seeds a raced deadline timer and an unrelated timer, both due
    // by the signal arrival. It asserts that only the deadline timer fires
    // ahead of the signal. Firing each due timer would also record
    // `TimerFired(t)` before the signal and fail this test.
    #[test]
    fn ingest_reorders_only_the_raced_deadline_timer_ahead_of_the_signal() {
        let conn = open();
        let exec = ExecutionId::new();
        store::insert_execution(
            &conn,
            exec,
            "wf",
            &exec.to_string(),
            &serde_json::json!(null),
        )
        .unwrap();

        store::stage_signal(&conn, exec, "go", &serde_json::json!("v"), 100, None).unwrap();
        // The raced deadline timer of THIS wait, due before the signal.
        queue::enqueue_timer(&conn, exec, "__signal_timeout:0:go", 60).unwrap();
        // An UNRELATED durable timer, also due before the signal. It must NOT
        // fire ahead of the signal.
        queue::enqueue_timer(&conn, exec, "t", 50).unwrap();

        // Commit so the assertions read the persisted state.
        let tx = conn.unchecked_transaction().unwrap();
        let produced = SignalIngest::plan(&tx, exec, 200, IngestBudget::default())
            .unwrap()
            .apply(&tx, exec)
            .unwrap();
        tx.commit().unwrap();
        assert!(
            produced,
            "a signal was consumed (and/or the deadline timer fired)"
        );

        let history = store::load_history(&conn, exec).unwrap();
        let fired: Vec<&str> = history
            .iter()
            .filter_map(|e| match e {
                autumn_harvest::WorkflowEvent::TimerFired { timer_id } => Some(timer_id.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(
            fired,
            vec!["__signal_timeout:0:go"],
            "ONLY the raced deadline timer may fire ahead of the signal; the \
             unrelated timer `t` must NOT (pre-fix this also fired `t`):\n{history:?}"
        );

        // The deadline TimerFired comes BEFORE the SignalReceived, so the timeout
        // wins against a late signal. The signal is still recorded.
        let deadline_pos = history
            .iter()
            .position(|e| matches!(e, autumn_harvest::WorkflowEvent::TimerFired { .. }))
            .expect("the deadline timer fired");
        let signal_pos = history
            .iter()
            .position(|e| matches!(e, autumn_harvest::WorkflowEvent::SignalReceived { .. }))
            .expect("the signal was consumed");
        assert!(
            deadline_pos < signal_pos,
            "the raced deadline TimerFired must precede the SignalReceived:\n{history:?}"
        );

        // The unrelated timer `t` is still armed. The ordinary drain pass fires
        // it, so the workflow's own timer await consumes it AFTER the signal.
        let t_fired: i64 = conn
            .query_row(
                "SELECT fired FROM harvest_timers WHERE exec_id = ?1 AND timer_id = 't'",
                rusqlite::params![exec.to_string()],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(
            t_fired, 0,
            "the unrelated timer `t` must remain unfired after ingest"
        );
    }

    // Issue #2020: a deadline goes ahead of the first signal that arrives after
    // it, and fires only once. Signals before it stay ahead of it.
    #[test]
    fn ingest_fires_each_deadline_once_in_arrival_order() {
        let conn = open();
        let exec = ExecutionId::new();
        store::insert_execution(
            &conn,
            exec,
            "wf",
            &exec.to_string(),
            &serde_json::json!(null),
        )
        .unwrap();
        store::stage_signal(&conn, exec, "go", &serde_json::json!("on_time"), 10, None).unwrap();
        store::stage_signal(&conn, exec, "go", &serde_json::json!("late"), 90, None).unwrap();
        store::stage_signal(&conn, exec, "go", &serde_json::json!("later"), 100, None).unwrap();
        queue::enqueue_timer(&conn, exec, "__signal_timeout:0:go", 60).unwrap();

        let ingest = SignalIngest::plan(&conn, exec, 120, IngestBudget::default()).unwrap();
        let order: Vec<String> = ingest
            .events()
            .map(|e| match e {
                autumn_harvest::WorkflowEvent::SignalReceived { payload, .. } => {
                    payload.as_str().unwrap_or_default().to_string()
                }
                autumn_harvest::WorkflowEvent::TimerFired { .. } => "deadline".to_string(),
                other => panic!("unexpected {other:?}"),
            })
            .collect();
        assert_eq!(order, ["on_time", "deadline", "late", "later"]);
    }

    // Issue #2020: a plan stops when it fills its budget. Later rows stay staged.
    #[test]
    fn a_plan_stops_at_its_budget() {
        let conn = open();
        let exec = ExecutionId::new();
        store::insert_execution(
            &conn,
            exec,
            "wf",
            &exec.to_string(),
            &serde_json::json!(null),
        )
        .unwrap();
        for i in 0..5 {
            store::stage_signal(&conn, exec, "go", &serde_json::json!(i), i, None).unwrap();
        }
        let policy = autumn_harvest::WorkflowHistoryPolicy::default().with_event_hard_cap(3);

        let ingest =
            SignalIngest::plan(&conn, exec, 10, IngestBudget::remaining(policy, 1, 0)).unwrap();
        assert_eq!(ingest.events().count(), 2, "the room under the cap");
        assert!(ingest.bytes > 0);
    }

    // Issue #2020: the budget holds per event, also inside one signal's group
    // of due deadlines.
    #[test]
    fn a_plan_checks_its_budget_before_each_deadline_event() {
        let conn = open();
        let exec = ExecutionId::new();
        store::insert_execution(
            &conn,
            exec,
            "wf",
            &exec.to_string(),
            &serde_json::json!(null),
        )
        .unwrap();
        for seq in 0..3 {
            queue::enqueue_timer(&conn, exec, &format!("__signal_timeout:{seq}:go"), 10).unwrap();
        }
        store::stage_signal(&conn, exec, "go", &serde_json::json!(1), 50, None).unwrap();
        let policy = autumn_harvest::WorkflowHistoryPolicy::default().with_event_hard_cap(3);

        let ingest =
            SignalIngest::plan(&conn, exec, 100, IngestBudget::remaining(policy, 1, 0)).unwrap();
        assert_eq!(ingest.events().count(), 2, "the room under the cap");
    }

    // Issue #2020: a plan writes nothing. A discarded cycle leaves every signal
    // staged and every timer armed.
    #[test]
    fn a_signal_ingest_plan_writes_nothing() {
        let conn = open();
        let exec = ExecutionId::new();
        store::insert_execution(
            &conn,
            exec,
            "wf",
            &exec.to_string(),
            &serde_json::json!(null),
        )
        .unwrap();
        store::stage_signal(&conn, exec, "go", &serde_json::json!(1), 100, None).unwrap();
        queue::enqueue_timer(&conn, exec, "__signal_timeout:0:go", 60).unwrap();

        let ingest = SignalIngest::plan(&conn, exec, 200, IngestBudget::default()).unwrap();
        assert_eq!(ingest.events().count(), 2, "a deadline and a signal");
        drop(ingest);

        assert!(store::load_history(&conn, exec).unwrap().is_empty());
        let mut staged = 0;
        store::for_each_pending_signal(&conn, exec, |_| {
            staged += 1;
            Ok(true)
        })
        .unwrap();
        assert_eq!(staged, 1);
        assert!(queue::has_unfired_timer(&conn, exec).unwrap());
    }

    // A POLICY retry's backoff anchors to the failure time (`failure_now`), not
    // to the cycle-start `now` (#1069). A body that used real time before it
    // failed must schedule its next attempt `delay` after the failure. Postgres
    // also computes the delay after it handles the result.
    //
    // The bug: `run_at = now + delay` used the cycle-start `now`. So the retry
    // was ready `delay` after cycle start, however long the body ran.
    #[test]
    fn retry_backoff_anchors_to_failure_time_not_cycle_start() {
        // The cycle starts at 1s, and the body fails at 46s. `fixed(60s)` arms
        // the retry at 106s, not at 61s.
        let run_at = requeued_run_at(
            Some(
                RetryPolicy::fixed(3, Duration::from_secs(60))
                    .with_jitter(autumn_harvest::policy::JitterPolicy::None),
            ),
            1_000,
            46_000,
        );
        assert_eq!(
            run_at,
            46_000 + 60_000,
            "backoff must anchor to failure_now (46s) + 60s, not cycle-start (1s) + 60s"
        );
        assert_ne!(
            run_at,
            1_000 + 60_000,
            "must NOT anchor to the cycle-start now"
        );

        // A body that ran LONGER than the delay must NOT be ready at once.
        // `run_at = failure_now + 10s` = 56s, after the failure at 46s. The bug
        // gave 1s + 10s = 11s, ready the moment the body failed. Postgres never
        // does that.
        let run_at = requeued_run_at(
            Some(
                RetryPolicy::fixed(3, Duration::from_secs(10))
                    .with_jitter(autumn_harvest::policy::JitterPolicy::None),
            ),
            1_000,
            46_000,
        );
        assert_eq!(run_at, 46_000 + 10_000);
        assert!(
            run_at > 46_000,
            "a retry whose delay is shorter than the body runtime must still be in the \
             future relative to the failure instant, not immediately ready"
        );
    }

    // The no-policy path still requeues at the cycle-start `now` and ignores
    // `failure_now`. So `queue::next_ready_task` re-claims it in the SAME
    // drain pass, and the retry sequence converges in one cycle. Under the wall
    // clock `failure_now >= now`, so it would push `run_at` past `now`. Then
    // `run_until_blocked` would return `WaitingTimer` early.
    #[test]
    fn raw_path_retry_requeues_at_cycle_now_ignoring_failure_now() {
        let run_at = requeued_run_at(None, 1_000, 99_999);
        assert_eq!(
            run_at, 1_000,
            "raw/no-policy path requeues at cycle-start now, never at failure_now"
        );
    }

    // A ZERO-delay policy (`fixed(n, 0ms)`) is an immediate retry. It must
    // requeue at the cycle-start `now`, not at `failure_now`. Under the wall
    // clock `failure_now > now`, so the retry would miss the drain pass. Then
    // `run_until_blocked` would return `WaitingTimer` and not converge in one
    // call. The wall-clock test
    // `declared_retry_policy_raises_attempts_over_registered_spec` catches that
    // end to end.
    #[test]
    fn zero_delay_policy_retry_requeues_at_cycle_now_not_failure_now() {
        let run_at = requeued_run_at(
            Some(RetryPolicy::fixed(4, Duration::from_millis(0))),
            1_000,
            99_999,
        );
        assert_eq!(
            run_at, 1_000,
            "a zero-delay policy retry is immediate: requeue at cycle-start now so it \
             re-claims this drain pass, never at failure_now"
        );
    }

    // A caught activity panic is encoded as the TYPED
    // `harvest_activity_failure_v1` envelope with `error_type = "HandlerPanic"`,
    // not as a plain string (#1069). The finalize path then treats a panic as
    // the Postgres worker does. A policy that marks `HandlerPanic`
    // non-retryable matches, and the terminal `ActivityFailed` records
    // `error_type = "HandlerPanic"`. Mirrors the core test
    // `handler_panic_activity_envelope_is_retryable_handler_panic`.
    #[test]
    fn handler_panic_activity_envelope_encodes_retryable_handler_panic() {
        let payload = handler_panic_activity_envelope("activity boom".to_string());
        // The retry classifier needs a typed envelope, so that
        // `RetryPolicy::is_non_retryable` can read the `error_type`.
        assert!(
            !payload.starts_with("activity boom"),
            "must be a versioned envelope, not the bare panic message"
        );
        let typed = autumn_harvest::failure::parse_typed_payload(&payload)
            .expect("a caught panic encodes a TYPED envelope, not a plain string");
        assert_eq!(
            typed.error_type,
            autumn_harvest::failure::ERROR_TYPE_HANDLER_PANIC,
        );
        assert!(
            !typed.non_retryable,
            "a caught panic is retryable (follows the activity's retry policy)"
        );
        // The terminal decode keeps the HandlerPanic class and the human message.
        let full = autumn_harvest::failure::parse_error_payload_full(&payload);
        assert_eq!(
            full.error_type,
            autumn_harvest::failure::ERROR_TYPE_HANDLER_PANIC,
        );
        assert_eq!(full.message, "activity boom", "raw panic message preserved");
        assert!(!full.non_retryable);
    }

    // Issue #252, #1069: a result-cap violation is encoded as the TYPED
    // `harvest_activity_failure_v1` envelope with `error_type =
    // "PayloadTooLarge"` and `non_retryable = true`. So the finalize path makes
    // it terminal and records the same typed metadata as the Postgres worker.
    #[test]
    fn payload_too_large_activity_envelope_encodes_non_retryable() {
        let payload = payload_too_large_activity_envelope("act", 4_000, 2_000);
        let typed = autumn_harvest::failure::parse_typed_payload(&payload)
            .expect("a cap violation encodes a TYPED envelope, not a plain string");
        assert_eq!(typed.error_type, "PayloadTooLarge");
        assert!(
            typed.non_retryable,
            "a result-cap violation is non-retryable (terminal on first attempt)"
        );
        let full = autumn_harvest::failure::parse_error_payload_full(&payload);
        assert_eq!(full.error_type, "PayloadTooLarge");
        assert!(full.non_retryable);
        assert!(
            full.message.contains("result exceeds cap"),
            "human message names the boundary: {}",
            full.message
        );
    }

    // Issue #252: an oversized SUCCESSFUL result becomes a non-retryable
    // `PayloadTooLarge` terminal `ActivityFailed`. It is NOT stored as an
    // unbounded `ActivityCompleted`, and NOT retried despite `max_attempts = 3`.
    // Mirrors `handle_activity_result` of the Postgres worker. The bug:
    // `finalize_within_tx` appended `ActivityCompleted` with the full payload.
    #[test]
    fn finalize_oversized_result_records_non_retryable_payload_too_large_terminal() {
        let mut conn = open();
        let exec = ExecutionId::new();
        store::insert_execution(
            &conn,
            exec,
            "wf",
            &exec.to_string(),
            &serde_json::json!(null),
        )
        .unwrap();
        let task = seed_running_task(&conn, exec, "act");

        // The SERIALIZED length of this JSON string exceeds the 2 MiB cap.
        let cap = usize::try_from(autumn_harvest::builder::DEFAULT_MAX_ACTIVITY_RESULT_BYTES)
            .expect("cap fits usize");
        let oversized = serde_json::json!("x".repeat(cap + 1));

        // `max_attempts = 3`, yet the non-retryable failure ends the activity
        // on the FIRST attempt.
        let produced = super::finalize_activity_result(
            &mut conn,
            exec,
            &task,
            3,
            0,
            0,
            Ok(oversized),
            &[],
            None,
        )
        .unwrap();
        assert!(
            produced,
            "an oversized result is a terminal event, not a retry"
        );

        let history = store::load_history(&conn, exec).unwrap();
        assert_eq!(history.len(), 1, "exactly one terminal event");
        match &history[0] {
            autumn_harvest::WorkflowEvent::ActivityFailed {
                error_type,
                non_retryable,
                error,
                ..
            } => {
                assert_eq!(error_type, "PayloadTooLarge");
                assert!(*non_retryable, "must be non-retryable");
                assert!(
                    error.contains("result exceeds cap"),
                    "human message names the boundary: {error}"
                );
                assert!(
                    !error.contains("harvest_activity_failure_v1"),
                    "the raw wire envelope must not leak into the event message"
                );
            }
            other => panic!("expected a PayloadTooLarge ActivityFailed, got {other:?}"),
        }
        assert_eq!(
            queue::task_state(&conn, &task.task_id).unwrap().as_deref(),
            Some("DONE"),
            "the task is terminal (not requeued for retry)"
        );
    }

    // Issue #252: a result UNDER the cap still completes normally.
    #[test]
    fn finalize_under_cap_result_completes_normally() {
        let mut conn = open();
        let exec = ExecutionId::new();
        store::insert_execution(
            &conn,
            exec,
            "wf",
            &exec.to_string(),
            &serde_json::json!(null),
        )
        .unwrap();
        let task = seed_running_task(&conn, exec, "act");

        let produced = super::finalize_activity_result(
            &mut conn,
            exec,
            &task,
            3,
            0,
            0,
            Ok(serde_json::json!({"ok": true})),
            &[],
            None,
        )
        .unwrap();
        assert!(produced);

        let history = store::load_history(&conn, exec).unwrap();
        assert_eq!(history.len(), 1);
        assert!(
            matches!(
                history[0],
                autumn_harvest::WorkflowEvent::ActivityCompleted { .. }
            ),
            "an under-cap result completes normally"
        );
    }

    /// The failure message of a deep result of the activity `act`.
    const DEEP_ACT_MESSAGE: &str = "activity 'act' result nests more than 100 levels";

    /// A value of `depth` nested one-element arrays.
    fn nested(depth: usize) -> serde_json::Value {
        let mut value = serde_json::json!(1);
        for _ in 0..depth {
            value = serde_json::Value::Array(vec![value]);
        }
        value
    }

    // Issue #2216: `serde_json` cannot read back a result past its read limit.
    // So a result nested past the cap becomes a non-retryable `PayloadTooDeep`
    // failure, as an oversized result does. The audit row holds the failure too.
    #[test]
    fn finalize_deep_result_records_non_retryable_payload_too_deep_terminal() {
        let mut conn = open();
        let exec = ExecutionId::new();
        store::insert_execution(
            &conn,
            exec,
            "wf",
            &exec.to_string(),
            &serde_json::json!(null),
        )
        .unwrap();
        let task = seed_running_task(&conn, exec, "act");
        let deep = nested(crate::MAX_PAYLOAD_DEPTH + 1);

        let produced =
            super::finalize_activity_result(&mut conn, exec, &task, 3, 0, 0, Ok(deep), &[], None)
                .unwrap();
        assert!(produced, "a deep result is a terminal event, not a retry");

        let history = store::load_history(&conn, exec).unwrap();
        assert_eq!(history.len(), 1, "exactly one terminal event");
        match &history[0] {
            autumn_harvest::WorkflowEvent::ActivityFailed {
                error_type,
                non_retryable,
                error,
                ..
            } => {
                assert_eq!(error_type, crate::PAYLOAD_TOO_DEEP_ERROR_TYPE);
                assert!(*non_retryable, "must be non-retryable");
                assert_eq!(error, DEEP_ACT_MESSAGE);
            }
            other => panic!("expected a PayloadTooDeep ActivityFailed, got {other:?}"),
        }
        assert_eq!(
            queue::task_state(&conn, &task.task_id).unwrap().as_deref(),
            Some("DONE"),
            "the task is terminal, not requeued"
        );
        let attempts = store::load_attempts(&conn, exec, "act").unwrap();
        assert_eq!(attempts.len(), 1);
        assert!(
            attempts[0].result.is_err(),
            "the audit row holds the failure"
        );
    }

    /// A local run of `act` that allows `max_attempts` attempts.
    fn local_run(max_attempts: u32) -> LocalRun {
        LocalRun {
            activity_id: ActivityExecId::new(),
            name: "act".to_string(),
            input: serde_json::json!(null),
            start_to_close: None,
            retry_policy: Some(RetryPolicy::fixed(max_attempts, Duration::ZERO)),
            failed_attempts: 0,
            last_error: None,
        }
    }

    // Issue #2216: a local result nested past the cap ends the activity on
    // the first attempt. It is not stored as `LocalActivityCompleted`.
    #[test]
    fn a_deep_local_result_ends_the_activity_on_the_first_attempt() {
        let run = local_run(3);
        for depth in [crate::MAX_PAYLOAD_DEPTH + 1, 1_000] {
            let (events, backoff) =
                local_attempt_events(ExecutionId::new(), &run, 1, Ok(nested(depth)));
            assert!(backoff.is_none(), "no retry follows");
            match events.as_slice() {
                [
                    autumn_harvest::WorkflowEvent::LocalActivityFailed { error, .. },
                    autumn_harvest::WorkflowEvent::LocalActivityExhausted { attempt: 1, .. },
                ] => assert_eq!(error, DEEP_ACT_MESSAGE),
                other => panic!("expected a failed and exhausted pair, got {other:?}"),
            }
        }
    }

    // Issue #2216: the depth check runs before the size check. So a result
    // that is too deep and too large fails as `PayloadTooDeep`.
    #[test]
    fn a_deep_and_oversized_result_fails_as_too_deep() {
        let mut conn = open();
        let exec = ExecutionId::new();
        store::insert_execution(
            &conn,
            exec,
            "wf",
            &exec.to_string(),
            &serde_json::json!(null),
        )
        .unwrap();
        let task = seed_running_task(&conn, exec, "act");
        let cap = usize::try_from(autumn_harvest::builder::DEFAULT_MAX_ACTIVITY_RESULT_BYTES)
            .expect("cap fits usize");
        let mut value = serde_json::json!("x".repeat(cap + 1));
        for _ in 0..=crate::MAX_PAYLOAD_DEPTH {
            value = serde_json::Value::Array(vec![value]);
        }

        super::finalize_activity_result(&mut conn, exec, &task, 1, 0, 0, Ok(value), &[], None)
            .unwrap();
        match &store::load_history(&conn, exec).unwrap()[..] {
            [autumn_harvest::WorkflowEvent::ActivityFailed { error_type, .. }] => {
                assert_eq!(error_type, crate::PAYLOAD_TOO_DEEP_ERROR_TYPE);
            }
            other => panic!("expected one ActivityFailed, got {other:?}"),
        }
    }

    // Issue #2216: a local result at the cap completes unchanged.
    #[test]
    fn a_local_result_at_the_cap_completes() {
        let capped = nested(crate::MAX_PAYLOAD_DEPTH);
        let (events, backoff) =
            local_attempt_events(ExecutionId::new(), &local_run(1), 1, Ok(capped.clone()));
        assert!(backoff.is_none());
        assert!(matches!(
            events.as_slice(),
            [autumn_harvest::WorkflowEvent::LocalActivityCompleted { output, .. }] if *output == capped
        ));
    }

    // A body that SUCCEEDS after its finalize clock reaches the total
    // schedule-to-close deadline is sealed `ActivityTimedOut { ScheduleToClose }`,
    // not `ActivityCompleted` (#1069). The pre-body clock (0) is under the
    // deadline (1000), so the body runs. The post-body clock (1500) is past it.
    // This is the inline analog of the Postgres timeout scanner. There, the
    // late completion loses the race: `complete` finds the row no longer
    // RUNNING. The two-valued clock models a deadline that elapses WHILE the
    // body runs.
    //
    // The bug: `drain_ready` had no finalize-time recheck, so the result was
    // recorded as `ActivityCompleted` past the total cap.
    #[tokio::test]
    async fn drain_ready_seals_schedule_to_close_when_deadline_elapses_during_a_successful_body() {
        let mut conn = open();
        let exec = ExecutionId::new();
        store::insert_execution(
            &conn,
            exec,
            "wf",
            &exec.to_string(),
            &serde_json::json!(null),
        )
        .unwrap();
        // `scheduled_at == run_at == 0`, so the deadline is 0 + 1000ms = 1000.
        seed_pending_activity(&conn, exec, "act");

        let mut activities = std::collections::HashMap::new();
        activities.insert("act".to_string(), spec_with_schedule_to_close(1_000, Ok));

        // The pre-body clock 0 passes the check, so the body runs. The
        // post-body clock 1500 is past the deadline, so the recheck seals it.
        let failure_now = advancing_finalize_clock(0, 1_500);
        let produced = drain_ready(
            &mut conn,
            exec,
            &test_owner(),
            0,
            &failure_now,
            &activities,
            false,
            ClaimSync::Full,
            None,
        )
        .await
        .unwrap();
        assert!(produced, "a terminal timeout event was appended");

        let history = store::load_history(&conn, exec).unwrap();
        assert!(
            history.iter().any(|e| matches!(
                e,
                autumn_harvest::WorkflowEvent::ActivityTimedOut {
                    timeout_type: autumn_harvest::TimeoutType::ScheduleToClose,
                    ..
                }
            )),
            "a body finalized past its total deadline must seal ActivityTimedOut \
             {{ ScheduleToClose }}:\n{history:?}"
        );
        assert!(
            !history
                .iter()
                .any(|e| matches!(e, autumn_harvest::WorkflowEvent::ActivityCompleted { .. })),
            "the late success must NOT record ActivityCompleted (RED pre-fix):\n{history:?}"
        );
        let task_state: String = conn
            .query_row("SELECT state FROM harvest_tasks", [], |r| r.get(0))
            .unwrap();
        assert_eq!(
            task_state, "DONE",
            "the timed-out task is terminal (not requeued)"
        );
    }

    // An operator fail-now that takes the claim before the start leaves no
    // start, and the body must not run, as on Postgres.
    #[test]
    fn a_claim_lost_before_the_start_runs_no_body() {
        let mut conn = open();
        let exec = ExecutionId::new();
        store::insert_execution(
            &conn,
            exec,
            "wf",
            &exec.to_string(),
            &serde_json::json!(null),
        )
        .unwrap();
        seed_pending_activity(&conn, exec, "act");
        let activities = one_activity();
        let owner = test_owner();
        let (task, spec, sync) =
            super::claim_ready(&mut conn, exec, 0, 0, &activities, &owner, ClaimSync::Full)
                .unwrap()
                .expect("the task is claimed");

        // A second writer fails the task while the claim is in flight.
        conn.execute(
            "UPDATE harvest_tasks SET state = 'FAILED' WHERE task_id = ?1",
            [&task.task_id],
        )
        .unwrap();

        let admit =
            super::breaker_admit(&mut conn, exec, &task, spec.unwrap(), &owner, 0, sync).unwrap();
        assert!(
            matches!(admit, super::BreakerAdmit::Lost),
            "a lost claim runs no body"
        );
        let history = store::load_history(&conn, exec).unwrap();
        assert!(
            !history
                .iter()
                .any(|e| matches!(e, autumn_harvest::WorkflowEvent::ActivityStarted { .. })),
            "a lost claim records no start:\n{history:?}"
        );
    }

    // A task past its total deadline at the claim runs no body. So it records
    // no start, as the Postgres timeout scan records none for a pending row.
    #[tokio::test]
    async fn a_task_past_its_deadline_at_claim_appends_no_start() {
        let mut conn = open();
        let exec = ExecutionId::new();
        store::insert_execution(
            &conn,
            exec,
            "wf",
            &exec.to_string(),
            &serde_json::json!(null),
        )
        .unwrap();
        seed_pending_activity(&conn, exec, "act");

        let ran = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let body_ran = ran.clone();
        let mut activities = std::collections::HashMap::new();
        activities.insert(
            "act".to_string(),
            spec_with_schedule_to_close(1_000, move |v| {
                body_ran.store(true, std::sync::atomic::Ordering::SeqCst);
                Ok(v)
            }),
        );

        // The claim clock 1500 is past the deadline 1000.
        let failure_now = || 1_500_i64;
        let produced = drain_ready(
            &mut conn,
            exec,
            &test_owner(),
            0,
            &failure_now,
            &activities,
            false,
            ClaimSync::Full,
            None,
        )
        .await
        .unwrap();
        assert!(produced);

        assert!(
            !ran.load(std::sync::atomic::Ordering::SeqCst),
            "no body ran"
        );
        let history = store::load_history(&conn, exec).unwrap();
        assert!(
            matches!(
                history[..],
                [autumn_harvest::WorkflowEvent::ActivityTimedOut {
                    timeout_type: autumn_harvest::TimeoutType::ScheduleToClose,
                    ..
                }]
            ),
            "only the timeout, with no start:\n{history:?}"
        );
    }

    // Control: a successful body whose finalize clock is still BEFORE the total
    // deadline completes normally. The recheck diverts only a LATE success.
    #[tokio::test]
    async fn drain_ready_completes_a_successful_body_finalized_before_the_deadline() {
        let mut conn = open();
        let exec = ExecutionId::new();
        store::insert_execution(
            &conn,
            exec,
            "wf",
            &exec.to_string(),
            &serde_json::json!(null),
        )
        .unwrap();
        seed_pending_activity(&conn, exec, "act");

        let mut activities = std::collections::HashMap::new();
        activities.insert("act".to_string(), spec_with_schedule_to_close(1_000, Ok));

        // The finalize clock 500 is under the deadline 1000.
        let failure_now = || 500_i64;
        let produced = drain_ready(
            &mut conn,
            exec,
            &test_owner(),
            0,
            &failure_now,
            &activities,
            false,
            ClaimSync::Full,
            None,
        )
        .await
        .unwrap();
        assert!(produced);

        // The body ran, so its start comes before the one terminal event.
        let history = store::load_history(&conn, exec).unwrap();
        assert_eq!(history.len(), 2, "one start and exactly one terminal event");
        assert!(
            matches!(
                history[..],
                [
                    autumn_harvest::WorkflowEvent::ActivityStarted { .. },
                    autumn_harvest::WorkflowEvent::ActivityCompleted { .. },
                ]
            ),
            "an under-deadline success completes normally:\n{history:?}"
        );
    }

    // The finalize-time schedule-to-close recheck runs for a FAILING body too
    // (#1069). A body that starts before its total deadline may return `Err`
    // after it. The ordinary `ActivityFailed` branch would then report a
    // past-cap timeout as an ordinary failure. The Postgres scanner times out
    // ANY running activity past `schedule_to_close`, whatever its result. So
    // this backend seals `ActivityTimedOut { ScheduleToClose }` for any result.
    // `max_attempts = 1` sends the failure to the terminal branch, not to a
    // retry. The pre-body clock is 0 and the post-body clock is 1500.
    //
    // The bug: the recheck ran only for `result.is_ok()`, so an Err body past
    // the deadline recorded `ActivityFailed`, not `ActivityTimedOut`.
    #[tokio::test]
    async fn drain_ready_seals_schedule_to_close_for_a_failing_body_finalized_past_the_deadline() {
        let mut conn = open();
        let exec = ExecutionId::new();
        store::insert_execution(
            &conn,
            exec,
            "wf",
            &exec.to_string(),
            &serde_json::json!(null),
        )
        .unwrap();
        // `scheduled_at == run_at == 0`, so the deadline is 0 + 1000ms = 1000.
        seed_pending_activity(&conn, exec, "act");

        let mut activities = std::collections::HashMap::new();
        activities.insert(
            "act".to_string(),
            spec_with_schedule_to_close(1_000, |_| Err("boom".to_string())),
        );

        // The pre-body clock 0 lets the body run. The post-body clock 1500 is
        // past the deadline, so the recheck seals the timeout despite the Err.
        let failure_now = advancing_finalize_clock(0, 1_500);
        let produced = drain_ready(
            &mut conn,
            exec,
            &test_owner(),
            0,
            &failure_now,
            &activities,
            false,
            ClaimSync::Full,
            None,
        )
        .await
        .unwrap();
        assert!(produced, "a terminal timeout event was appended");

        let history = store::load_history(&conn, exec).unwrap();
        assert!(
            history.iter().any(|e| matches!(
                e,
                autumn_harvest::WorkflowEvent::ActivityTimedOut {
                    timeout_type: autumn_harvest::TimeoutType::ScheduleToClose,
                    ..
                }
            )),
            "a FAILING body finalized past its total deadline must seal ActivityTimedOut \
             {{ ScheduleToClose }} (RED pre-fix: recorded ActivityFailed):\n{history:?}"
        );
        assert!(
            !history
                .iter()
                .any(|e| matches!(e, autumn_harvest::WorkflowEvent::ActivityFailed { .. })),
            "the past-deadline failure must NOT record ActivityFailed (RED pre-fix):\n{history:?}"
        );
        let task_state: String = conn
            .query_row("SELECT state FROM harvest_tasks", [], |r| r.get(0))
            .unwrap();
        assert_eq!(
            task_state, "DONE",
            "the timed-out task is terminal (not requeued)"
        );
    }

    // A ZERO-DELAY retry whose deadline elapsed WHILE the body ran seals
    // `ActivityTimedOut { ScheduleToClose }` and is NOT requeued (#1069). The
    // pre-requeue check in `finalize_within_tx` compares the next `run_at`
    // against the deadline. For a zero-delay retry that is the stale
    // cycle-start `now`, still under the deadline. The finalize-time recheck
    // uses the post-body clock, so it seals the timeout BEFORE the retry
    // branch. `max_attempts = 2` and no retry policy take the immediate
    // requeue path (`run_at = now`).
    //
    // The bug: the recheck ran only for `result.is_ok()`. So the Err body
    // requeued at the stale `now` (0 < 1000) and ran a second attempt past the
    // cap.
    #[tokio::test]
    async fn drain_ready_seals_schedule_to_close_for_a_zero_delay_retry_finalized_past_the_deadline()
     {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};

        let mut conn = open();
        let exec = ExecutionId::new();
        store::insert_execution(
            &conn,
            exec,
            "wf",
            &exec.to_string(),
            &serde_json::json!(null),
        )
        .unwrap();
        // `scheduled_at == run_at == 0`, so the deadline is 0 + 1000ms = 1000.
        seed_pending_activity(&conn, exec, "act");

        // The body counts its calls: the bug ran it twice, the fix runs it once.
        let calls = Arc::new(AtomicUsize::new(0));
        let body_calls = Arc::clone(&calls);
        let spec = {
            let mut s = ActivitySpec::new(2, move |_| {
                body_calls.fetch_add(1, Ordering::SeqCst);
                Err("boom".to_string())
            });
            s.schedule_to_close = Some(Duration::from_secs(1));
            s
        };
        let mut activities = std::collections::HashMap::new();
        activities.insert("act".to_string(), spec);

        // At the pre-body clock 0, the stale zero-delay `run_at = 0` passes
        // the retry-path check. The post-body clock 1500 is past the deadline,
        // so the finalize recheck seals the timeout.
        let failure_now = advancing_finalize_clock(0, 1_500);
        let produced = drain_ready(
            &mut conn,
            exec,
            &test_owner(),
            0,
            &failure_now,
            &activities,
            false,
            ClaimSync::Full,
            None,
        )
        .await
        .unwrap();
        assert!(produced);

        let history = store::load_history(&conn, exec).unwrap();
        assert!(
            history.iter().any(|e| matches!(
                e,
                autumn_harvest::WorkflowEvent::ActivityTimedOut {
                    timeout_type: autumn_harvest::TimeoutType::ScheduleToClose,
                    ..
                }
            )),
            "a zero-delay retry past the total deadline must seal ActivityTimedOut \
             {{ ScheduleToClose }} (RED pre-fix: requeued at the stale cycle now and \
             retried past the cap):\n{history:?}"
        );
        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "the body must run ONCE then be sealed — NOT retried past the cap \
             (RED pre-fix ran it twice)"
        );
        let task_state: String = conn
            .query_row("SELECT state FROM harvest_tasks", [], |r| r.get(0))
            .unwrap();
        assert_eq!(
            task_state, "DONE",
            "the timed-out task is terminal, not requeued PENDING"
        );
    }

    // A `MarkerRecorded` event for the race-in-flight helpers that gate
    // settle-after-first-terminal in `drain_ready` (issue #600).
    fn marker(name: &str) -> autumn_harvest::WorkflowEvent {
        autumn_harvest::WorkflowEvent::MarkerRecorded {
            name: name.to_string(),
            details: serde_json::json!(2),
        }
    }

    #[test]
    fn history_unsettled_race_detects_open_marker_without_a_winner() {
        assert!(history_has_unsettled_activity_race(&[marker("race:0")]));
        // An open marker and the winner of the same seq → settled.
        assert!(!history_has_unsettled_activity_race(&[
            marker("race:0"),
            marker("race_winner:0"),
        ]));
        // A winner for a DIFFERENT seq does not settle the open one.
        assert!(history_has_unsettled_activity_race(&[
            marker("race:0"),
            marker("race_winner:1"),
        ]));
        // Two races, one still open.
        assert!(history_has_unsettled_activity_race(&[
            marker("race:0"),
            marker("race_winner:0"),
            marker("race:1"),
        ]));
        assert!(!history_has_unsettled_activity_race(&[
            marker("fan_out:3"),
            marker("side_effect:0"),
        ]));
        assert!(!history_has_unsettled_activity_race(&[]));
    }

    #[test]
    fn commands_open_race_matches_only_the_open_marker() {
        use autumn_harvest::WorkflowCommand;
        let open = WorkflowCommand::RecordMarker {
            name: "race:0".to_string(),
            details: serde_json::json!(2),
        };
        assert!(commands_open_activity_race(std::slice::from_ref(&open)));
        // The winner marker does not start with `race:`, so it does not open a
        // race.
        let winner = WorkflowCommand::RecordMarker {
            name: "race_winner:0".to_string(),
            details: serde_json::json!(0),
        };
        assert!(!commands_open_activity_race(std::slice::from_ref(&winner)));
        // A fan-out marker is not a race.
        let fan_out = WorkflowCommand::RecordMarker {
            name: "fan_out:3".to_string(),
            details: serde_json::json!(3),
        };
        assert!(!commands_open_activity_race(std::slice::from_ref(&fan_out)));
        assert!(!commands_open_activity_race(&[]));
    }

    // ── Claim and late-registration freeze are atomic (#1080) ─────
    //
    // The `RUNNING` claim and the first-claim freeze commit in ONE transaction.
    // So a crash between them cannot leave a committed `RUNNING` unfrozen row.
    // A reopen would reclaim such a row as `PENDING`, still unfrozen. A
    // re-registration under a CHANGED spec would then freeze the NEW defaults
    // and alter the contract of a claimed task.

    /// `(state, defaults_frozen)` of the single task row for `exec`.
    fn state_and_frozen(conn: &Connection, exec: ExecutionId) -> (String, i64) {
        conn.query_row(
            "SELECT state, defaults_frozen FROM harvest_tasks WHERE exec_id = ?1",
            [exec.to_string()],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap()
    }

    fn seed_exec_with_pending_activity(conn: &Connection, exec: ExecutionId, name: &str) {
        store::insert_execution(
            conn,
            exec,
            "wf",
            &exec.to_string(),
            &serde_json::json!(null),
        )
        .unwrap();
        // Enqueued UNFROZEN, the late-registration shape.
        seed_pending_activity(conn, exec, name);
    }

    /// The claim (`RUNNING` flip) and the freeze of a late-registered task commit
    /// ATOMICALLY. After the commit the row is `RUNNING` **and** frozen. The bug
    /// froze in a SEPARATE transaction after the `RUNNING` commit, so a committed
    /// `RUNNING` unfrozen state existed in the gap.
    #[test]
    fn late_registration_claim_and_freeze_are_atomic() {
        let mut conn = open();
        let exec = ExecutionId::new();
        seed_exec_with_pending_activity(&conn, exec, "act");
        let spec = ActivitySpec::new(3, |_| Ok(serde_json::json!(null)));

        // One transaction for the claim and the freeze, as in `drain_ready`.
        let (tx, mut task) = queue::claim_next_ready_task_tx(&mut conn, exec, 0)
            .unwrap()
            .expect("a ready task");
        assert!(!task.defaults_frozen, "the seeded task is unfrozen");
        super::freeze_defaults_at_claim(
            &tx,
            exec,
            &mut task,
            &spec,
            &TEST_RUN_DEFAULTS,
            &HashMap::new(),
        )
        .unwrap();
        tx.commit().unwrap();

        let (state, frozen) = state_and_frozen(&conn, exec);
        assert_eq!(state, "RUNNING", "the claim committed RUNNING");
        assert_eq!(frozen, 1, "...and the freeze committed atomically with it");
        assert!(
            !(state == "RUNNING" && frozen == 0),
            "invariant: no committed RUNNING+unfrozen row for a late-registered task",
        );
    }

    /// A crash after the `RUNNING` flip but before the freeze commits rolls back
    /// the WHOLE claim, because both share one transaction. The row returns to
    /// `PENDING` and unfrozen. No committed `RUNNING` unfrozen row is left for a
    /// reopen and re-registration to freeze against a changed spec. The bug
    /// committed `RUNNING` at once, so the same crash left exactly that row.
    #[test]
    fn late_registration_frozen_defaults_survive_a_crash_in_the_claim_gap() {
        let mut conn = open();
        let exec = ExecutionId::new();
        seed_exec_with_pending_activity(&conn, exec, "act");

        // Model the crash: open the claim, which flips the row to RUNNING inside
        // the transaction, then drop it before the freeze. The drop rolls back
        // the RUNNING flip too.
        {
            let (tx, task) = queue::claim_next_ready_task_tx(&mut conn, exec, 0)
                .unwrap()
                .expect("a ready task");
            assert!(!task.defaults_frozen);
            // [crash — the freeze never runs and nothing commits]
            drop(tx);
        }

        // The claim rolled back: the row is PENDING and still unfrozen. No
        // committed RUNNING unfrozen row was left for a reopen
        // (`reclaim_orphaned_running`) and a re-registration to freeze.
        let (state, frozen) = state_and_frozen(&conn, exec);
        assert_eq!(
            state, "PENDING",
            "the uncommitted claim rolled back — no orphaned RUNNING row",
        );
        assert_eq!(frozen, 0, "still unfrozen — the freeze never committed");
        assert!(
            !(state == "RUNNING" && frozen == 0),
            "a crash in the claim→freeze gap must never leave a committed RUNNING+unfrozen row",
        );

        // The row is re-claimable and freezes against the spec registered at
        // the first successful claim.
        let spec = ActivitySpec::new(2, |_| Ok(serde_json::json!(null)));
        let (tx, mut task) = queue::claim_next_ready_task_tx(&mut conn, exec, 0)
            .unwrap()
            .expect("re-claimable after the rolled-back gap");
        super::freeze_defaults_at_claim(
            &tx,
            exec,
            &mut task,
            &spec,
            &TEST_RUN_DEFAULTS,
            &HashMap::new(),
        )
        .unwrap();
        tx.commit().unwrap();
        let (state, frozen) = state_and_frozen(&conn, exec);
        assert_eq!(
            (state.as_str(), frozen),
            ("RUNNING", 1),
            "the re-claim freezes atomically",
        );
        assert_eq!(
            task.max_attempts,
            Some(2),
            "frozen from the spec registered at the real first claim",
        );
    }

    /// `reclaim_orphaned_running` flips a stranded RUNNING row to PENDING but must
    /// NOT reset `defaults_frozen`. So a crash and reopen cannot re-resolve the
    /// retry and deadline contract against a changed registry.
    #[test]
    fn reclaim_orphaned_running_preserves_defaults_frozen() {
        let conn = open();
        let exec = ExecutionId::new();
        store::insert_execution(
            &conn,
            exec,
            "wf",
            &exec.to_string(),
            &serde_json::json!(null),
        )
        .unwrap();
        // A FROZEN, stranded-RUNNING task.
        queue::enqueue_activity(
            &conn,
            exec,
            ActivityExecId::new(),
            "act",
            &serde_json::json!({}),
            "default",
            0,
            Some(3),
            None,
            None,
            None,
            true,
        )
        .unwrap();
        conn.execute("UPDATE harvest_tasks SET state = 'RUNNING'", [])
            .unwrap();

        let n = queue::reclaim_orphaned_running(&conn).unwrap();
        assert_eq!(n, 1, "the stranded RUNNING row is reclaimed");
        let (state, frozen) = state_and_frozen(&conn, exec);
        assert_eq!(state, "PENDING", "reclaim flips RUNNING → PENDING");
        assert_eq!(
            frozen, 1,
            "reclaim must NOT reset defaults_frozen (the frozen contract survives)",
        );
    }

    /// The claim transaction RELEASES the `BEGIN IMMEDIATE` write lock and rolls
    /// back the `RUNNING` flip when the freeze fails mid-claim (#1080).
    ///
    /// A `BEFORE UPDATE OF defaults_frozen` trigger aborts the freeze `UPDATE`,
    /// which sets `defaults_frozen = 1`. The state-only claim `UPDATE` does not
    /// touch that column. So the claim flips the row, and then the freeze
    /// fails. On the error the test drops the transaction, as the `?` in
    /// `drain_ready` does. Both the freeze and the `RUNNING` flip roll back.
    ///
    /// Asserts:
    /// - (a) The row stays `PENDING` and unfrozen, with no `RUNNING` orphan.
    /// - (b) A SECOND connection with `busy_timeout = 0` takes the write lock at
    ///   once. A held transaction would fail with `SQLITE_BUSY`.
    ///
    /// The test uses a temp FILE database, because an in-memory database is
    /// private to one connection.
    #[test]
    fn claim_tx_error_path_releases_the_write_lock() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("claim.sqlite3");
        let mut conn = Connection::open(&path).unwrap();
        // `busy_timeout = 0` makes a held lock fail fast with SQLITE_BUSY. WAL
        // mirrors the runtime.
        conn.execute_batch("PRAGMA busy_timeout = 0;\nPRAGMA journal_mode = WAL;")
            .unwrap();
        conn.execute_batch(schema::SCHEMA).unwrap();
        crate::codec::install_identity(&conn).unwrap();

        let exec = ExecutionId::new();
        seed_exec_with_pending_activity(&conn, exec, "act");

        // Abort each UPDATE that sets `defaults_frozen = 1`. The state-only
        // claim UPDATE is not affected.
        conn.execute_batch(
            "CREATE TRIGGER block_freeze BEFORE UPDATE OF defaults_frozen ON harvest_tasks \
             WHEN NEW.defaults_frozen = 1 \
             BEGIN SELECT RAISE(ABORT, 'injected freeze failure'); END;",
        )
        .unwrap();

        let spec = ActivitySpec::new(3, |_| Ok(serde_json::json!(null)));

        // The claim flips RUNNING inside the transaction, then the trigger
        // aborts the freeze.
        {
            let (tx, mut task) = queue::claim_next_ready_task_tx(&mut conn, exec, 0)
                .unwrap()
                .expect("a ready task");
            let err = super::freeze_defaults_at_claim(
                &tx,
                exec,
                &mut task,
                &spec,
                &TEST_RUN_DEFAULTS,
                &HashMap::new(),
            )
            .unwrap_err();
            assert!(
                matches!(err, crate::error::SqliteError::Sqlite(_)),
                "the injected freeze failure surfaces as a Sqlite error, got {err:?}",
            );
            drop(tx); // rollback (mirrors drain_ready dropping the tx on `?`)
        }

        // (a) The RUNNING flip rolled back with the failed freeze.
        let (state, frozen) = state_and_frozen(&conn, exec);
        assert_eq!(
            state, "PENDING",
            "the RUNNING flip rolled back with the failed freeze",
        );
        assert_eq!(frozen, 0, "still unfrozen — the freeze never committed");

        // (b) A second connection takes the write lock at once, so the
        //     transaction released it.
        let other = Connection::open(&path).unwrap();
        other.execute_batch("PRAGMA busy_timeout = 0;").unwrap();
        other.execute_batch("BEGIN IMMEDIATE; COMMIT;").expect(
            "a competing connection must acquire the BEGIN IMMEDIATE write lock — no SQLITE_BUSY",
        );

        // With the trigger gone, the PENDING row re-claims and freezes.
        conn.execute_batch("DROP TRIGGER block_freeze").unwrap();
        let (tx, mut task) = queue::claim_next_ready_task_tx(&mut conn, exec, 0)
            .unwrap()
            .expect("re-claimable after the rolled-back error path");
        super::freeze_defaults_at_claim(
            &tx,
            exec,
            &mut task,
            &spec,
            &TEST_RUN_DEFAULTS,
            &HashMap::new(),
        )
        .unwrap();
        tx.commit().unwrap();
        let (state, frozen) = state_and_frozen(&conn, exec);
        assert_eq!(
            (state.as_str(), frozen),
            ("RUNNING", 1),
            "clean recovery: the row claims + freezes atomically",
        );
    }

    /// A WAL file with the runtime pragmas, and one run with one task.
    fn wal_file_with_task(frozen: bool) -> (tempfile::TempDir, Connection, ExecutionId) {
        let dir = tempfile::tempdir().unwrap();
        let conn = Connection::open(dir.path().join("claim.sqlite3")).unwrap();
        conn.execute_batch("PRAGMA journal_mode = WAL;\nPRAGMA synchronous = FULL;")
            .unwrap();
        conn.execute_batch(schema::SCHEMA).unwrap();
        crate::codec::install_identity(&conn).unwrap();
        let exec = ExecutionId::new();
        seed_exec_with_pending_activity(&conn, exec, "act");
        if frozen {
            conn.execute(
                "UPDATE harvest_tasks SET defaults_frozen = 1, max_attempts = 1",
                [],
            )
            .unwrap();
        }
        (dir, conn, exec)
    }

    /// The `PRAGMA synchronous` level: `2` is `FULL` and `1` is `NORMAL`.
    fn sync_level(conn: &Connection) -> i64 {
        conn.query_row("PRAGMA synchronous", [], |row| row.get(0))
            .unwrap()
    }

    fn one_activity() -> HashMap<String, ActivitySpec> {
        let spec = ActivitySpec::new(3, |_| Ok(serde_json::json!(null)));
        HashMap::from([("act".to_string(), spec)])
    }

    /// A deferred claim takes a frozen task, and each later commit is synced
    /// again.
    #[test]
    fn a_deferred_claim_takes_a_frozen_task_and_restores_the_sync_level() {
        let (_dir, mut conn, exec) = wal_file_with_task(true);
        let activities = one_activity();

        let claimed = super::claim_ready(
            &mut conn,
            exec,
            0,
            0,
            &activities,
            &test_owner(),
            ClaimSync::Deferred,
        )
        .unwrap();

        assert!(claimed.is_some(), "the frozen task is claimed");
        assert_eq!(state_and_frozen(&conn, exec), ("RUNNING".to_string(), 1));
        assert_eq!(sync_level(&conn), 2, "the level is FULL after the claim");
    }

    /// The transaction with no commit sync never commits a freeze (issue
    /// #1068). It rolls back, and the synced claim then takes the task.
    #[test]
    fn a_deferred_claim_leaves_the_freeze_to_a_synced_claim() {
        let (_dir, mut conn, exec) = wal_file_with_task(false);
        let activities = one_activity();

        let scan = super::ClaimScan {
            exec_id: exec,
            now: 0,
            claim_now: 0,
            activities: &activities,
            labels: &TEST_LABELS,
            breakers: &TEST_BREAKERS,
            held: None,
            overrides: &TEST_RUN_DEFAULTS,
            served: None,
            build: "",
        };
        let relaxed = super::claim_in_tx(&mut conn, &scan, true, &mut Vec::new()).unwrap();
        assert!(matches!(relaxed, super::Claimed::NeedsSync));
        assert_eq!(
            state_and_frozen(&conn, exec),
            ("PENDING".to_string(), 0),
            "the relaxed transaction rolled back",
        );

        let claimed = super::claim_ready(
            &mut conn,
            exec,
            0,
            0,
            &activities,
            &test_owner(),
            ClaimSync::Deferred,
        )
        .unwrap();
        assert!(claimed.is_some(), "the synced claim takes the task");
        assert_eq!(state_and_frozen(&conn, exec), ("RUNNING".to_string(), 1));
        assert_eq!(sync_level(&conn), 2);
    }

    /// An error in a deferred claim still restores the sync level, and the
    /// task stays claimable.
    #[test]
    fn a_failed_deferred_claim_restores_the_sync_level() {
        let (_dir, mut conn, exec) = wal_file_with_task(true);
        let no_activities = HashMap::new();

        let claimed = super::claim_ready(
            &mut conn,
            exec,
            0,
            0,
            &no_activities,
            &test_owner(),
            ClaimSync::Deferred,
        );

        assert!(claimed.is_err(), "an unregistered activity is an error");
        assert_eq!(state_and_frozen(&conn, exec), ("PENDING".to_string(), 1));
        assert_eq!(sync_level(&conn), 2, "the level is FULL after the error");
    }

    /// With no ready task a deferred claim reports none and restores the
    /// sync level.
    #[test]
    fn an_idle_deferred_claim_restores_the_sync_level() {
        let (_dir, mut conn, exec) = wal_file_with_task(true);
        let activities = one_activity();
        conn.execute("UPDATE harvest_tasks SET run_at = 10", [])
            .unwrap();

        let claimed = super::claim_ready(
            &mut conn,
            exec,
            0,
            0,
            &activities,
            &test_owner(),
            ClaimSync::Deferred,
        )
        .unwrap();

        assert!(claimed.is_none(), "the task is not ready yet");
        assert_eq!(sync_level(&conn), 2);
    }

    /// A dropped guard restores the sync level, as on an unwind.
    #[test]
    fn a_dropped_relaxed_sync_restores_the_sync_level() {
        let (_dir, mut conn, _exec) = wal_file_with_task(true);

        let relaxed = super::RelaxedSync::begin(&mut conn).unwrap();
        assert_eq!(sync_level(relaxed.conn), 1, "the level is NORMAL inside");
        drop(relaxed);

        assert_eq!(sync_level(&conn), 2);
    }

    /// A full claim never changes the sync level.
    #[test]
    fn a_full_claim_keeps_the_sync_level() {
        let (_dir, mut conn, exec) = wal_file_with_task(false);
        let activities = one_activity();

        let claimed = super::claim_ready(
            &mut conn,
            exec,
            0,
            0,
            &activities,
            &test_owner(),
            ClaimSync::Full,
        )
        .unwrap();

        assert!(claimed.is_some());
        assert_eq!(state_and_frozen(&conn, exec), ("RUNNING".to_string(), 1));
        assert_eq!(sync_level(&conn), 2);
    }

    /// A span between two send times longer than the timeout is silent,
    /// whatever the arrival order of the heartbeats.
    #[test]
    fn a_span_between_heartbeats_past_the_timeout_is_silent() {
        let start = std::time::Instant::now();
        let at = |ms| start + Duration::from_millis(ms);
        let timeout = Duration::from_millis(50);
        assert!(!silent_between(start, &[at(40), at(80)], timeout));
        assert!(!silent_between(start, &[at(80), at(40)], timeout), "sorted");
        assert!(silent_between(start, &[at(60)], timeout), "before the beat");
        assert!(silent_between(start, &[at(10), at(70)], timeout), "between");
        assert!(!silent_between(at(100), &[at(90)], timeout), "an old beat");
    }
}
