//! Local activities.

use autumn_harvest::llm_ledger::LlmCall;
use autumn_harvest::timeout_rules::TimeoutKind;
use autumn_harvest::write_ledger::StagedWrites;
use autumn_harvest::{ExecutionId, WorkflowEvent};
use serde_json::Value;

use crate::error::{SqliteError, SqliteResult};
use crate::history_cap::{CapCheck, CapRoom};
use crate::remote_decision::{RecordedAttempt, RecordedLocal};
use crate::remote_task::RemoteLlmCall;
use crate::{store, worker};

use super::SqliteRuntime;
use super::outcome::RunState;
use super::spec::ActivitySpec;
use super::support::duration_to_millis_ceil;

impl SqliteRuntime {
    /// Run the attempts of one local activity after its cycle commits (issue
    /// #2029). Returns the run state if the run ended.
    ///
    /// The attempts start after the failures that history records, so a
    /// crash resumes at the next attempt. Each result commits in its own
    /// transaction, within the history caps. The context sees the result on
    /// the next replay, as on Postgres.
    ///
    /// A retry with a backoff stores `local_retry_at` and ends the cycle. The
    /// drive then returns `WaitingTimer` until that time. Postgres sleeps
    /// inline instead.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn run_local_activity(
        &mut self,
        exec: ExecutionId,
        owner: &worker::RunOwner<'_>,
        run: worker::LocalRun,
        caps: &CapCheck<'_>,
        now: i64,
        failure_now: &(dyn Fn() -> i64 + Send + Sync),
        cancel_reason: Option<&str>,
    ) -> SqliteResult<Option<RunState>> {
        let mut previous_failure = run.last_error.clone();
        let config = store::run_config(&self.conn, exec)?;
        let deadline = config.earliest_deadline();
        // The first deadline of the run bounds an attempt. That is the run
        // deadline or the chain deadline. The drive awaits the attempt
        // serially, so no later pass can end the run while it runs. The
        // Postgres scan ends the run at either deadline. The seal names the
        // chain when both deadlines have passed, because the chain wins.
        let fired = |(at, kind): (i64, TimeoutKind), now: i64| {
            config.fired_timeout(now).unwrap_or((at, kind))
        };
        for attempt in run.failed_attempts.saturating_add(1)..=run.max_attempts() {
            let spec = self
                .activities
                .get(&run.name)
                .ok_or_else(|| SqliteError::unregistered(&run.name))?;
            // Issue #2029: an attempt stops at the first deadline. A run past
            // it ends `TIMED_OUT`, and the attempt records no result.
            let left = match deadline {
                Some(first @ (at, _)) if failure_now() >= at => {
                    let now = failure_now();
                    return self.seal_timed_out(exec, fired(first, now), now).map(Some);
                }
                Some((at, _)) => Some(std::time::Duration::from_millis(
                    at.saturating_sub(failure_now()).max(0).unsigned_abs(),
                )),
                None => None,
            };
            let (result, llm_calls, staged_writes) = worker::run_local_attempt(
                exec,
                owner,
                spec,
                &run,
                attempt,
                previous_failure,
                left,
                (failure_now(), config.queue()),
            )
            .await;
            if let Some(first) = deadline.filter(|(at, _)| failure_now() >= *at) {
                let now = failure_now();
                return self.seal_timed_out(exec, fired(first, now), now).map(Some);
            }
            let outcome = AttemptOutcome {
                attempt,
                result,
                llm_calls: &llm_calls,
                staged_writes: staged_writes.as_ref(),
            };
            let (end, failure) = self.commit_local_attempt(
                exec,
                &run,
                outcome,
                caps,
                now,
                failure_now,
                cancel_reason,
            )?;
            // The next attempt sees the stored message, as on Postgres.
            previous_failure = failure;
            match end {
                AttemptEnd::Closed(state) => return Ok(Some(state)),
                AttemptEnd::Done => break,
                AttemptEnd::Next => {}
            }
        }
        Ok(None)
    }

    /// Append the attempts of one local activity that the deciding process
    /// of a remote cycle ran. The driver runs no body.
    ///
    /// Each attempt commits as an inline attempt does, within the history
    /// caps. An attempt that history already records is skipped. With no
    /// recorded attempt the activity stays scheduled, and the next decision
    /// runs it. Returns the run state if the run ended.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn append_recorded_local(
        &mut self,
        exec: ExecutionId,
        run: &worker::LocalRun,
        recorded: Option<&RecordedLocal>,
        caps: &CapCheck<'_>,
        now: i64,
        failure_now: &(dyn Fn() -> i64 + Send + Sync),
        cancel_reason: Option<&str>,
    ) -> SqliteResult<Option<RunState>> {
        let Some(recorded) = recorded.filter(|recorded| recorded.activity_id == run.activity_id)
        else {
            return Ok(None);
        };
        // A run past its first deadline ends `TIMED_OUT`, and no result of
        // the attempts lands.
        let config = store::run_config(&self.conn, exec)?;
        if let Some(first @ (at, _)) = config.earliest_deadline()
            && failure_now() >= at
        {
            let now = failure_now();
            let fired = config.fired_timeout(now).unwrap_or(first);
            return self.seal_timed_out(exec, fired, now).map(Some);
        }
        let fresh = recorded
            .attempts
            .iter()
            .filter(|attempt| attempt.attempt > run.failed_attempts)
            .filter(|attempt| attempt.attempt <= run.max_attempts());
        for recorded in fresh {
            let llm_calls: Vec<LlmCall> = recorded.llm_calls.iter().map(LlmCall::from).collect();
            let staged_writes = crate::write_ledger::from_remote(
                self.write_ledger.as_ref(),
                autumn_harvest::write_ledger::AttemptIdentity::new(
                    exec,
                    run.activity_id,
                    &run.name,
                    recorded.attempt,
                ),
                &recorded.staged_writes,
            );
            let outcome = AttemptOutcome {
                attempt: recorded.attempt,
                result: recorded.result.clone(),
                llm_calls: &llm_calls,
                staged_writes: staged_writes.as_ref(),
            };
            let (end, _) = self.commit_local_attempt(
                exec,
                run,
                outcome,
                caps,
                now,
                failure_now,
                cancel_reason,
            )?;
            match end {
                AttemptEnd::Closed(state) => return Ok(Some(state)),
                AttemptEnd::Done => break,
                AttemptEnd::Next => {}
            }
        }
        Ok(None)
    }

    /// Commit the result of one local attempt in its own transaction.
    ///
    /// Returns how the attempts go on, and the stored error of a failure.
    /// An inline attempt and a recorded remote attempt both commit here,
    /// so both write the same events.
    #[allow(clippy::too_many_arguments)]
    fn commit_local_attempt(
        &mut self,
        exec: ExecutionId,
        run: &worker::LocalRun,
        outcome: AttemptOutcome<'_>,
        caps: &CapCheck<'_>,
        now: i64,
        failure_now: &(dyn Fn() -> i64 + Send + Sync),
        cancel_reason: Option<&str>,
    ) -> SqliteResult<(AttemptEnd, Option<String>)> {
        let AttemptOutcome {
            attempt,
            result,
            llm_calls,
            staged_writes,
        } = outcome;
        let (events, backoff) = worker::local_attempt_events(exec, run, attempt, result);
        let failure = events.iter().find_map(|event| match event {
            WorkflowEvent::LocalActivityFailed { error, .. } => Some(error.clone()),
            _ => None,
        });
        // A backoff parks the run until `retry_at`. The drive does not
        // sleep, so it never blocks the caller's async runtime.
        let retry_at = backoff
            .filter(|delay| !delay.is_zero())
            .map(|delay| failure_now().saturating_add(duration_to_millis_ceil(delay)));
        // A completion writes its LLM calls in this transaction (issue
        // #2275).
        let tx = self.conn.transaction()?;
        worker::append_local_events(
            &tx,
            exec,
            &events,
            &run.name,
            llm_calls,
            staged_writes,
            failure_now(),
        )?;
        if let Some(at) = retry_at {
            store::set_local_retry_at(&tx, exec, at)?;
        }
        if let Some(reason) = caps.reached(&tx, exec)? {
            drop(tx);
            // As on Postgres, the attempt's first event stays, so the side
            // effect that ran has a recorded result. The run then ends at
            // the cap. A pending cancel wins over a cap, as on the drive.
            if let Some(first) = events.first() {
                let tx = self.conn.transaction()?;
                worker::append_local_events(
                    &tx,
                    exec,
                    std::slice::from_ref(first),
                    &run.name,
                    llm_calls,
                    staged_writes,
                    failure_now(),
                )?;
                tx.commit()?;
            }
            // The attempt ran, so the close reads the clock again (issue
            // #2026).
            let closed_at = failure_now();
            let state = match cancel_reason {
                Some(cancel) => self.seal_cancelled(exec, cancel, None, closed_at)?,
                None => self.fail_for_history_cap(exec, &reason, now, closed_at)?,
            };
            return Ok((AttemptEnd::Closed(state), failure));
        }
        tx.commit()?;
        let end = if backoff.is_none() || retry_at.is_some() {
            AttemptEnd::Done
        } else {
            AttemptEnd::Next
        };
        Ok((end, failure))
    }
}

/// The result of one local attempt, before its commit.
struct AttemptOutcome<'a> {
    /// The attempt number, from 1.
    attempt: u32,
    /// The output of the body, or its error text.
    result: Result<Value, String>,
    /// The LLM calls of a completed attempt.
    llm_calls: &'a [LlmCall],
    /// The staged write ledger rows of a completed attempt.
    staged_writes: Option<&'a StagedWrites>,
}

/// How the attempts of a local activity go on after one commit.
enum AttemptEnd {
    /// The commit ended the run in this state.
    Closed(RunState),
    /// The activity is done, or it waits for its backoff.
    Done,
    /// The next attempt runs at once.
    Next,
}

/// Run the attempts of `run` as the deciding process of a remote cycle,
/// and record each result.
///
/// The attempts follow the rules of an inline drive: they start after the
/// failures that history records, and a backoff ends them. `deadline_at`
/// is the first deadline of the decision: the run deadline or the chain
/// deadline, as an inline attempt reads it. An attempt never starts past
/// it, and an attempt that ends past it records nothing. The driver then
/// ends the run `TIMED_OUT`. A completed attempt carries the write ledger
/// entries that it staged, and the settle stores them. `queue` is the queue
/// of the run. A
/// panic counter names it, as the counter of an inline attempt does.
///
/// `room` is the room of the caps that the attempts commit under. The
/// attempts stop at the attempt whose commit reaches a cap, because the
/// settle ends the run there. An inline drive stops at the same attempt.
pub(super) async fn record_local_attempts(
    exec: ExecutionId,
    (owner, queue): (&worker::RunOwner<'_>, &str),
    spec: &ActivitySpec,
    run: &worker::LocalRun,
    (deadline_at, room): (Option<i64>, Option<&CapRoom>),
    now: &(dyn Fn() -> i64 + Send + Sync),
) -> RecordedLocal {
    let mut previous_failure = run.last_error.clone();
    let mut attempts = Vec::new();
    // The events that the recorded attempts add to the history.
    let mut added = 0_u64;
    for attempt in run.failed_attempts.saturating_add(1)..=run.max_attempts() {
        let left = match deadline_at {
            Some(at) if now() >= at => break,
            Some(at) => Some(std::time::Duration::from_millis(
                at.saturating_sub(now()).max(0).unsigned_abs(),
            )),
            None => None,
        };
        let (result, llm_calls, staged_writes) = worker::run_local_attempt(
            exec,
            owner,
            spec,
            run,
            attempt,
            previous_failure,
            left,
            (now(), queue),
        )
        .await;
        if deadline_at.is_some_and(|at| now() >= at) {
            break;
        }
        let (events, backoff) = worker::local_attempt_events(exec, run, attempt, result.clone());
        previous_failure = events.iter().find_map(|event| match event {
            WorkflowEvent::LocalActivityFailed { error, .. } => Some(error.clone()),
            _ => None,
        });
        attempts.push(RecordedAttempt {
            attempt,
            result,
            llm_calls: llm_calls.iter().map(RemoteLlmCall::from).collect(),
            staged_writes: staged_writes
                .as_ref()
                .map(autumn_harvest::write_ledger::StagedWrites::to_wire)
                .unwrap_or_default(),
        });
        // Only a failure with no backoff runs the next attempt at once.
        if !backoff.is_some_and(|delay| delay.is_zero()) {
            break;
        }
        // The commit of this attempt reaches a cap, so the settle ends the
        // run there. An inline drive runs no next attempt, so none runs here.
        added = added.saturating_add(u64::try_from(events.len()).unwrap_or(u64::MAX));
        if room.is_some_and(|room| room.reached_after(added, "").is_some()) {
            break;
        }
    }
    RecordedLocal {
        activity_id: run.activity_id,
        attempts,
    }
}
