//! Local activities.

use autumn_harvest::timeout_rules::TimeoutKind;
use autumn_harvest::{ExecutionId, WorkflowEvent};

use crate::error::{SqliteError, SqliteResult};
use crate::history_cap::CapCheck;
use crate::{store, worker};

use super::SqliteRuntime;
use super::outcome::RunState;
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
                failure_now(),
            )
            .await;
            if let Some(first) = deadline.filter(|(at, _)| failure_now() >= *at) {
                let now = failure_now();
                return self.seal_timed_out(exec, fired(first, now), now).map(Some);
            }
            let (events, backoff) = worker::local_attempt_events(exec, &run, attempt, result);
            // The next attempt sees the stored message, as on Postgres.
            previous_failure = events.iter().find_map(|event| match event {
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
                &llm_calls,
                staged_writes.as_ref(),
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
                        &llm_calls,
                        staged_writes.as_ref(),
                        failure_now(),
                    )?;
                    tx.commit()?;
                }
                // The attempt ran, so the close reads the clock again (issue
                // #2026).
                let closed_at = failure_now();
                return match cancel_reason {
                    Some(cancel) => self.seal_cancelled(exec, cancel, None, closed_at).map(Some),
                    None => self
                        .fail_for_history_cap(exec, &reason, now, closed_at)
                        .map(Some),
                };
            }
            tx.commit()?;
            if backoff.is_none() || retry_at.is_some() {
                break;
            }
        }
        Ok(None)
    }
}
