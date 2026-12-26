//! Pause and resume of a workflow run.
//!
//! The rules follow the Postgres `pause_workflow_execution` and
//! `resume_workflow_execution`:
//!
//! - A pause appends `WorkflowExecutionPaused`, moves the run to `PAUSED` and
//!   stores the time, the reason and the actor. A repeat pause appends
//!   nothing and returns the stored provenance.
//! - A resume appends `WorkflowExecutionResumed`, moves the run back to
//!   `RUNNING` and shifts the open deadlines by the pause span. A resume of a
//!   run that is not paused changes nothing.
//! - A pause past the ceiling resumes with the actor
//!   [`AUTO_RESUME_ACTOR`].
//! - A pause that changes the run records `harvest.workflow.paused`, and a
//!   resume that changes it records `harvest.workflow.pause_duration`. Each
//!   one records after its commit, through the shared rule of Postgres.
//!
//! Replay skips both events, so a paused history replays on any backend.
//!
//! One rule differs. A paused Postgres run holds only its workflow task, so
//! its activities run and its timers fire. A paused run on this backend runs
//! no cycle. Its activities and timers run inside the cycle, so they wait for
//! the resume too. A due timer then fires at the first cycle after it.

use std::time::Duration;

use autumn_harvest::telemetry::{emit_workflow_paused, emit_workflow_resumed};
use autumn_harvest::{ExecutionId, WorkflowEvent};
use jiff::Timestamp;

use crate::error::{SqliteError, SqliteResult};
use crate::pause::{self as stored, PAUSED_STATE};
use crate::store;

use super::SqliteRuntime;

/// The longest pause reason, in characters. It is the Postgres limit.
pub const MAX_PAUSE_REASON_LEN: usize = 500;

/// The actor of a resume that the pause ceiling starts. It is the Postgres
/// actor.
pub const AUTO_RESUME_ACTOR: &str = "auto-resume(timeout)";

/// The largest shift of a resume, in microseconds: 100 years. Postgres
/// clamps its shift to the same bound.
const MAX_PAUSE_SHIFT_MICROS: i64 = 100 * 365 * 24 * 3600 * 1_000_000;

/// The result of [`SqliteRuntime::pause_workflow`]. The fields match the
/// Postgres `PausedWorkflowExecution`. A run on this backend has no task
/// queue, so the queue name is absent.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[non_exhaustive]
pub struct PausedWorkflowExecution {
    /// The paused run.
    pub exec_id: ExecutionId,
    /// The state after the call. It is always `PAUSED`.
    pub state: String,
    /// The stored reason, if any.
    pub reason: Option<String>,
    /// The actor of the pause.
    pub actor: String,
    /// `true` when this call paused the run. `false` when the run was
    /// already paused.
    pub newly_paused: bool,
    /// The time of the pause. A repeat call returns the first time.
    pub paused_at: Option<Timestamp>,
    /// The workflow type.
    pub workflow_name: String,
}

/// The result of [`SqliteRuntime::resume_workflow`]. The fields match the
/// Postgres `ResumedWorkflowExecution`, without the queue name.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
#[non_exhaustive]
pub struct ResumedWorkflowExecution {
    /// The run of the call.
    pub exec_id: ExecutionId,
    /// `RUNNING` after a resume. The unchanged state after a no-op.
    pub state: String,
    /// The actor of the resume.
    pub actor: String,
    /// The seconds that the run spent paused. It is `0.0` for a no-op.
    pub pause_duration_secs: f64,
    /// `true` when this call resumed the run.
    pub newly_resumed: bool,
    /// The workflow type.
    pub workflow_name: String,
}

/// The trimmed actor, or `anonymous` when it is blank, as on Postgres.
fn actor_or_anonymous(actor: &str) -> String {
    let actor = actor.trim();
    if actor.is_empty() { "anonymous" } else { actor }.to_string()
}

/// The pause span from `paused_at` to `at`, in microseconds. A clock skew
/// can put `paused_at` after `at`, so the span is never negative.
fn pause_span_micros(paused_at: Option<i64>, at: i64) -> i64 {
    paused_at.map_or(0, |p| at.saturating_sub(p).max(0))
}

/// A span in whole milliseconds, rounded up and clamped to
/// [`MAX_PAUSE_SHIFT_MICROS`]. A shift never charges paused time to a
/// deadline.
fn shift_millis(span_micros: i64) -> i64 {
    let span = span_micros.min(MAX_PAUSE_SHIFT_MICROS);
    span.div_euclid(1000) + i64::from(span.rem_euclid(1000) > 0)
}

/// The timestamp of stored epoch microseconds.
fn timestamp_of(micros: i64) -> SqliteResult<Timestamp> {
    Timestamp::from_microsecond(micros).map_err(|_| SqliteError::corrupt("paused_at"))
}

impl SqliteRuntime {
    /// Pause `exec`.
    ///
    /// One transaction appends `WorkflowExecutionPaused`, moves the run to
    /// `PAUSED`, and stores the time, the reason and the actor. A paused run
    /// runs no cycle, so its activities and timers wait too. A published
    /// task that no file admitted goes back to `PENDING` in the same
    /// transaction, so it waits as an inline task does. A drive returns
    /// [`RunState::Paused`](crate::RunState::Paused). Signals stay staged
    /// until the resume. An update is refused with
    /// [`SqliteError::WorkflowPaused`]. A cancel or a terminate ends the run
    /// at once. A paused run never times out.
    ///
    /// The reason and the actor are trimmed. A blank reason is no reason,
    /// and a blank actor is `anonymous`, as on Postgres. A repeat call on a
    /// paused run appends nothing and returns the stored provenance with
    /// `newly_paused` set to `false`.
    ///
    /// # Errors
    ///
    /// - [`SqliteError::PauseReasonTooLong`] for a reason over
    ///   [`MAX_PAUSE_REASON_LEN`] characters.
    /// - [`SqliteError::ExecutionNotFound`] for an unknown id.
    /// - [`SqliteError::WorkflowNotRunning`] for a terminal run. A run past
    ///   its deadline ends `TIMED_OUT` first.
    /// - [`SqliteError::PauseRefused`] for a run with a pending cancel.
    /// - A persistence error if the pause cannot be written.
    pub fn pause_workflow(
        &mut self,
        exec: ExecutionId,
        reason: Option<&str>,
        actor: &str,
    ) -> SqliteResult<PausedWorkflowExecution> {
        let actor = actor_or_anonymous(actor);
        let reason = reason.map(str::trim).filter(|r| !r.is_empty());
        if reason.is_some_and(|r| r.chars().count() > MAX_PAUSE_REASON_LEN) {
            return Err(SqliteError::PauseReasonTooLong {
                limit: MAX_PAUSE_REASON_LEN,
            });
        }
        self.seal_if_overdue(exec)?;
        let paused_at = (self.now_fn)();
        let tx = self.conn.transaction()?;
        let row = stored::pause_row(&tx, exec)?;
        match row.state.as_str() {
            "RUNNING" => {}
            PAUSED_STATE => {
                return Ok(PausedWorkflowExecution {
                    exec_id: exec,
                    state: PAUSED_STATE.to_string(),
                    reason: row.reason,
                    actor: row.actor.unwrap_or(actor),
                    newly_paused: false,
                    paused_at: row.paused_at.map(timestamp_of).transpose()?,
                    workflow_name: row.workflow_name,
                });
            }
            _ => {
                return Err(SqliteError::WorkflowNotRunning {
                    execution_id: exec,
                    state: row.state,
                });
            }
        }
        if let Some(reason) = row.cancel_reason {
            return Err(SqliteError::PauseRefused {
                execution_id: exec,
                reason,
            });
        }
        store::append_event(
            &tx,
            exec,
            &WorkflowEvent::WorkflowExecutionPaused {
                paused_at,
                reason: reason.map(ToOwned::to_owned),
                actor: actor.clone(),
            },
        )?;
        stored::set_paused(&tx, exec, paused_at.as_microsecond(), reason, &actor)?;
        // A published task that no file admitted waits in the file again,
        // so the pause holds it as it holds an inline task.
        crate::remote_task::withdraw_unadmitted(&tx, crate::remote_task::PauseScope::Run(exec))?;
        tx.commit()?;
        // The next cycle after the resume replays from the store.
        self.history_cache.forget(exec);
        // A paused run holds no slot. Its admitted body passes the slot
        // gate again after the resume, see `decision_slots`.
        self.remote_decisions.release_admitted_slot(exec);
        emit_workflow_paused(
            self.metrics.as_ref(),
            true,
            &row.workflow_name,
            &row.queue_name,
        );
        Ok(PausedWorkflowExecution {
            exec_id: exec,
            state: PAUSED_STATE.to_string(),
            reason: reason.map(ToOwned::to_owned),
            actor,
            newly_paused: true,
            paused_at: Some(paused_at),
            workflow_name: row.workflow_name,
        })
    }

    /// Resume `exec`.
    ///
    /// One transaction appends `WorkflowExecutionResumed`, moves the run back
    /// to `RUNNING` and clears the pause record. The run deadline moves later
    /// by the pause span. So do the deadlines of the open activity and
    /// external tasks. Thus paused time does not count against them. Signals that
    /// arrived in the pause reach the body at the next drive, in order.
    ///
    /// A resume of a run that is not paused, terminal included, changes
    /// nothing. It returns the current state with `newly_resumed` set to
    /// `false`, as on Postgres. So an operator can retry it.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::ExecutionNotFound`] for an unknown id, or a
    /// persistence error if the resume cannot be written.
    pub fn resume_workflow(
        &mut self,
        exec: ExecutionId,
        actor: &str,
    ) -> SqliteResult<ResumedWorkflowExecution> {
        let now = (self.now_fn)();
        self.resume_at(exec, actor, now)
    }

    /// [`resume_workflow`](Self::resume_workflow) at `resumed_at`.
    pub(super) fn resume_at(
        &mut self,
        exec: ExecutionId,
        actor: &str,
        resumed_at: Timestamp,
    ) -> SqliteResult<ResumedWorkflowExecution> {
        let actor = actor_or_anonymous(actor);
        let tx = self.conn.transaction()?;
        let row = stored::pause_row(&tx, exec)?;
        if row.state != PAUSED_STATE {
            return Ok(ResumedWorkflowExecution {
                exec_id: exec,
                state: row.state,
                actor,
                pause_duration_secs: 0.0,
                newly_resumed: false,
                workflow_name: row.workflow_name,
            });
        }
        let span = pause_span_micros(row.paused_at, resumed_at.as_microsecond());
        // Seconds from microseconds. A span this long loses no precision
        // that matters to a duration report.
        #[allow(clippy::cast_precision_loss)]
        let pause_duration_secs = span as f64 / 1_000_000.0;
        let span_ms = shift_millis(span);
        store::append_event(
            &tx,
            exec,
            &WorkflowEvent::WorkflowExecutionResumed {
                resumed_at,
                actor: actor.clone(),
            },
        )?;
        stored::set_resumed(&tx, exec, span_ms)?;
        if span_ms > 0 {
            stored::shift_open_work(&tx, exec, span_ms, resumed_at.as_millisecond())?;
        }
        tx.commit()?;
        self.history_cache.forget(exec);
        emit_workflow_resumed(
            self.metrics.as_ref(),
            true,
            &row.workflow_name,
            &row.queue_name,
            pause_duration_secs,
        );
        Ok(ResumedWorkflowExecution {
            exec_id: exec,
            state: "RUNNING".to_string(),
            actor,
            pause_duration_secs,
            newly_resumed: true,
            workflow_name: row.workflow_name,
        })
    }

    /// Set the longest pause. A drive at or after `paused_at + max` resumes
    /// the run with the actor [`AUTO_RESUME_ACTOR`]. The default is the
    /// Postgres default of 24 hours.
    ///
    /// A zero ceiling resumes a pause at the next drive. A ceiling over 100
    /// years never ends a pause.
    pub const fn set_max_workflow_pause_duration(&mut self, max: Duration) {
        self.max_workflow_pause_duration = max;
    }

    /// The longest pause. See
    /// [`set_max_workflow_pause_duration`](Self::set_max_workflow_pause_duration).
    #[must_use]
    pub const fn max_workflow_pause_duration(&self) -> Duration {
        self.max_workflow_pause_duration
    }

    /// The pause ceiling in microseconds, or `None` when it is over the
    /// 100-year bound.
    fn pause_ceiling_micros(&self) -> Option<i64> {
        i64::try_from(self.max_workflow_pause_duration.as_micros())
            .ok()
            .filter(|micros| *micros <= MAX_PAUSE_SHIFT_MICROS)
    }

    /// The pause ceiling in whole milliseconds, rounded up, for the wake
    /// read.
    pub(super) fn pause_ceiling_ms(&self) -> Option<i64> {
        self.pause_ceiling_micros().map(shift_millis)
    }

    /// Whether a pause at `paused_at` epoch microseconds has passed the
    /// ceiling at `now` epoch milliseconds.
    fn pause_expired(&self, paused_at: Option<i64>, now: i64) -> bool {
        match (paused_at, self.pause_ceiling_micros()) {
            (Some(paused_at), Some(max)) => {
                now.saturating_mul(1000).saturating_sub(paused_at) >= max
            }
            _ => false,
        }
    }

    /// The deadline shift that a resume of `exec` at `now` epoch
    /// milliseconds gives, in milliseconds. It is zero unless the run is
    /// paused.
    ///
    /// A deadline check in a pause adds this shift. So a check before the
    /// resume and a check after it give the same answer.
    pub(super) fn pending_pause_shift_ms(&self, exec: ExecutionId, now: i64) -> SqliteResult<i64> {
        let row = stored::pause_row(&self.conn, exec)?;
        if row.state != PAUSED_STATE {
            return Ok(0);
        }
        Ok(shift_millis(pause_span_micros(
            row.paused_at,
            now.saturating_mul(1000),
        )))
    }

    /// Resume `exec` if its pause has passed the ceiling at `now` epoch
    /// milliseconds. Returns `true` when it resumed the run.
    pub(super) fn resume_if_expired(&mut self, exec: ExecutionId, now: i64) -> SqliteResult<bool> {
        let row = stored::pause_row(&self.conn, exec)?;
        if row.state != PAUSED_STATE || !self.pause_expired(row.paused_at, now) {
            return Ok(false);
        }
        let at = Timestamp::from_millisecond(now).map_err(|_| SqliteError::corrupt("now"))?;
        Ok(self.resume_at(exec, AUTO_RESUME_ACTOR, at)?.newly_resumed)
    }

    /// Resume each run whose pause has passed the ceiling at `now` epoch
    /// milliseconds, as the Postgres auto-resume scanner does. Returns
    /// `true` when it resumed a run.
    pub(super) fn auto_resume_expired(&mut self, now: i64) -> SqliteResult<bool> {
        let Some(max) = self.pause_ceiling_micros() else {
            return Ok(false);
        };
        let cutoff = now.saturating_mul(1000).saturating_sub(max);
        let mut resumed = false;
        for exec in stored::expired(&self.conn, cutoff)? {
            resumed |= self.resume_if_expired(exec, now)?;
        }
        Ok(resumed)
    }
}

#[cfg(test)]
mod tests {
    use super::{MAX_PAUSE_SHIFT_MICROS, pause_span_micros, shift_millis};

    #[test]
    fn the_shift_rounds_up_and_clamps() {
        assert_eq!(shift_millis(0), 0);
        assert_eq!(shift_millis(1), 1);
        assert_eq!(shift_millis(1_000), 1);
        assert_eq!(shift_millis(1_001), 2);
        assert_eq!(shift_millis(i64::MAX), MAX_PAUSE_SHIFT_MICROS / 1000);
    }

    #[test]
    fn a_skewed_clock_gives_no_negative_span() {
        assert_eq!(pause_span_micros(Some(10), 5), 0);
        assert_eq!(pause_span_micros(None, 5), 0);
        assert_eq!(pause_span_micros(Some(5), 10), 5);
    }
}
