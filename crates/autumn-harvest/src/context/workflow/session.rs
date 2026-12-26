//! Session acquisition from a workflow.

use crate::context::WorkflowContext;
use crate::context::activity_input::ActivityInput;
use crate::context::command::WorkflowCommand;
use crate::context::session::{
    SESSION_ACQUIRE_ACTIVITY_NAME, SESSION_DROP_RELEASE_ACTIVITY_NAME, Session, SessionOptions,
};
use crate::context::timer::duration_to_millis_saturating;
use crate::error::{HarvestError, HarvestResult};
use crate::replay::HistoryMatch;
use crate::types::SessionId;
use serde_json::Value;
use tokio::sync::oneshot;

impl WorkflowContext {
    // ── Worker sessions (issue #606) ────────────────────────────────────────

    /// Generate the next worker-session sequence number for marker naming
    /// (mirrors `next_fan_out_seq`/`next_race_seq`).
    pub(in crate::context) fn next_session_seq(&self) -> u32 {
        let mut seq = self.session_seq.lock().expect("session_seq lock poisoned");
        *seq += 1;
        *seq
    }

    /// Resolve a worker session's deterministic identity.
    ///
    /// On the **first live dispatch** (past end of history), it generates a
    /// fresh [`SessionId`] and pushes a `RecordMarker { name: "session:{seq}"
    /// }` command. So every future replay recovers the identical id. On
    /// **replay**, it returns the id recorded at this cursor position.
    ///
    /// This is the entire determinism contract for worker sessions — **no
    /// new `WorkflowEvent` variant is introduced**. The session's *physical
    /// worker binding* is resolved separately (via the session-acquire
    /// activity's recorded output) and is non-replayed runtime routing
    /// state, exactly like activity placement today.
    pub(in crate::context) fn resolve_session_id(&self, seq: u32) -> HarvestResult<SessionId> {
        let marker_result = self.match_history(|m| m.match_session_marker(seq));
        match marker_result {
            HistoryMatch::NoMatch => {
                self.check_strict_replay_no_match(&format!("MarkerRecorded(session:{seq})"))?;
                let session_id = SessionId::new();
                self.push_command(WorkflowCommand::RecordMarker {
                    name: format!("session:{seq}"),
                    details: Value::from(session_id.to_string()),
                });
                Ok(session_id)
            }
            HistoryMatch::Matched { output } => {
                let uuid_str = output.as_str().ok_or_else(|| {
                    self.nd_error(
                        format!("session #{seq}: recorded marker value is not a string"),
                        None,
                        None,
                        None,
                    )
                })?;
                uuid_str.parse::<SessionId>().map_err(|e| {
                    self.nd_error(
                        format!(
                            "session #{seq}: recorded marker value '{uuid_str}' is not a \
                             valid UUID: {e}"
                        ),
                        None,
                        None,
                        None,
                    )
                })
            }
            HistoryMatch::Diverged {
                expected,
                actual,
                event_index,
            } => Err(self.nd_error(
                format!(
                    "session #{seq}: history has {expected} but current code supplies {actual}"
                ),
                event_index,
                Some(expected),
                Some(actual),
            )),
            _ => unreachable!("match_session_marker only returns Matched, NoMatch, or Diverged"),
        }
    }

    /// Open a worker session (issue #606) that pins activities to one worker.
    ///
    /// The group of activities runs on one physical worker for the life of the
    /// session. So they can share machine-local state, such as a downloaded
    /// file, a warmed cache or GPU memory.
    ///
    /// Blocks (suspends the workflow) until a worker with a free session slot
    /// (`WorkerConfig::max_concurrent_sessions`) acquires the session, or
    /// fails with [`HarvestError::SessionAcquireTimeout`] if none does within
    /// `options.acquisition_timeout`.
    ///
    /// # Determinism
    ///
    /// The session's identity is a [`SessionId`] recorded once via the
    /// existing `MarkerRecorded` mechanism — **no new `WorkflowEvent`
    /// variant**. The recorded output of the internal
    /// `__harvest_session_acquire` activity gives the session's *physical
    /// worker binding*, like any other activity result. So replay recovers
    /// the same host worker id, whichever worker is available at replay time.
    ///
    /// # Errors
    ///
    /// - [`HarvestError::Cancelled`] if the workflow has been cancelled.
    /// - [`HarvestError::SessionAcquireTimeout`] if no worker acquires the
    ///   session within `options.acquisition_timeout`.
    /// - [`HarvestError::SessionBroken`] if the session's host worker dies or
    ///   drains before the acquire activity's result is recorded (surfaced
    ///   identically to a broken session discovered later, mid-pipeline).
    /// - [`HarvestError::Config`] if called inside a cancellation scope
    ///   (issue #1984).
    pub async fn create_session(&self, options: SessionOptions) -> HarvestResult<Session<'_>> {
        self.check_cancellation()?;
        // Issue #1984: a scope cancel drops the body, and a dropped session is
        // never released. Reject the operation, as for a mutex.
        self.reject_in_cancellable_scope("ctx.create_session")?;

        let seq = self.next_session_seq();
        let session_id = self.resolve_session_id(seq)?;
        let host_worker_id = self
            .dispatch_session_acquire(session_id, &options)
            .await
            .map_err(|err| match err {
                HarvestError::Timeout {
                    timeout_type: crate::error::TimeoutType::ScheduleToStart,
                    ..
                } => {
                    // Count only the live discovery of the timeout. A replay of
                    // the same recorded terminal outcome must not increment the
                    // metric again on every later cycle.
                    if !self.is_replaying() {
                        self.metrics.record_session_acquisition(
                            &options.queue,
                            crate::telemetry::SessionAcquisitionOutcome::TimedOut,
                        );
                    }
                    HarvestError::SessionAcquireTimeout {
                        session_id,
                        queue: options.queue.clone(),
                        timeout_ms: duration_to_millis_saturating(options.acquisition_timeout),
                    }
                }
                HarvestError::ActivityFailed {
                    error_type, source, ..
                } if error_type == crate::failure::ERROR_TYPE_SESSION_BROKEN => {
                    // Defensive only -- the acquire task itself never carries
                    // `session_id`, so the broken-session scanner can never
                    // target it; this arm cannot actually be reached today.
                    // The `Broken` metric is emitted from the genuinely
                    // reachable path instead: `Session::broken_session_error`
                    // (member-activity/`complete()` failures).
                    HarvestError::SessionBroken {
                        session_id,
                        reason: source.to_string(),
                    }
                }
                other => other,
            })?;

        Ok(Session {
            ctx: self,
            id: session_id,
            host_worker_id,
            queue: options.queue,
            settled: false,
        })
    }

    /// Whether history already holds a drop release for `session` (issue
    /// #2193).
    ///
    /// This reads the matcher directly. The read moves no cursor and runs no
    /// signal handler.
    pub(in crate::context) fn history_released_session(&self, session: SessionId) -> bool {
        self.matcher
            .lock()
            .expect("matcher lock poisoned")
            .has_drop_release(session)
    }

    /// Push the release of a dropped [`Session`] (issue #2193).
    ///
    /// The command is hard-pinned to the host, like any session activity. Its
    /// receiver is closed, so no body awaits the result.
    pub(in crate::context) fn push_drop_release(
        &self,
        session: SessionId,
        host_worker_id: String,
        queue: String,
    ) {
        let (result_tx, result_rx) = oneshot::channel();
        drop(result_rx);
        self.push_command(WorkflowCommand::ScheduleActivity {
            activity_id: self.next_activity_id(),
            name: SESSION_DROP_RELEASE_ACTIVITY_NAME.to_string(),
            input: Value::from(session.to_string()),
            queue,
            retry_policy_override: None,
            start_to_close_override: None,
            session_id: Some(session),
            session_worker_id: Some(host_worker_id),
            schedule_to_start_override: None,
            result_writer: false,
            result_tx,
        });
    }

    /// Dispatch the internal session-acquire activity and resolve it to a
    /// host worker id. Not exposed to workflow authors — [`Self::create_session`]
    /// is the public entry point.
    async fn dispatch_session_acquire(
        &self,
        session_id: SessionId,
        options: &SessionOptions,
    ) -> HarvestResult<String> {
        let raw = self
            .execute_activity_raw_full(
                SESSION_ACQUIRE_ACTIVITY_NAME,
                ActivityInput::ready(serde_json::json!(session_id.to_string())),
                &options.queue,
                None,
                None,
                // The acquire task is never hard-pinned to a worker -- it has
                // no resolved host yet; discovering one is its entire job.
                None,
                None,
                Some(options.acquisition_timeout),
                false,
            )
            .await?;
        raw.as_str().map(str::to_string).ok_or_else(|| {
            self.nd_error(
                format!(
                    "session {session_id} acquire activity returned a non-string worker id: \
                     {raw:?}"
                ),
                None,
                None,
                None,
            )
        })
    }
}
