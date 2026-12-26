//! Worker sessions: reserved activity names, options and the session handle.

use super::WorkflowContext;
use super::activity_input::ActivityInput;
use crate::error::{HarvestError, HarvestResult};
use crate::types::SessionId;
use serde_json::Value;

// ---------------------------------------------------------------------------
// Worker sessions (issue #606)
// ---------------------------------------------------------------------------

/// Reserved activity name for a worker session's acquisition step.
///
/// [`WorkflowContext::create_session`] dispatches it as an ordinary activity,
/// with the full replay, suspend and persist machinery. Its recorded
/// `ActivityCompleted { output }` holds the host worker id. That record makes
/// the physical binding of a session replay-deterministic. `replay.rs` needs
/// no special case for it. The worker intercepts this reserved name before
/// regular handler dispatch (see `process_activity_task`).
pub const SESSION_ACQUIRE_ACTIVITY_NAME: &str = "__harvest_session_acquire";

/// Reserved activity name for a worker session's release step
/// ([`Session::complete`]). Hard-pinned to the session's host worker exactly
/// like a member activity, so only the host frees its own in-process slot.
pub const SESSION_RELEASE_ACTIVITY_NAME: &str = "__harvest_session_release";

/// Reserved activity name for the release that a dropped [`Session`] issues
/// (issue #2193).
///
/// No body awaits it. Replay treats its records as transparent, so it never
/// shifts a positional match.
pub const SESSION_DROP_RELEASE_ACTIVITY_NAME: &str = "__harvest_session_drop_release";

/// Returns `true` when `name` is one of the reserved worker-session internal
/// activity names (issue #606): `__harvest_session_acquire`,
/// `__harvest_session_release` or `__harvest_session_drop_release` (#2193).
///
/// All three are always registered in `HandlerRegistry::activities`. The
/// enqueue-time handler lookup then never hard-fails on them. Each has
/// `default_queue: None`. Each is dispatched on the *caller-supplied* session
/// queue (`SessionOptions::queue`) at the point `create_session`,
/// `Session::complete` or a session drop runs. None uses a fixed queue of its
/// own.
///
/// A preflight or readiness check can derive the queues that a deployment
/// needs a worker on. It reads `default_queue.unwrap_or("default")` from every
/// registered activity. That check must exclude these three names. Otherwise a
/// deployment with no session-based workflow is wrongly reported as requiring
/// a worker on `"default"`.
#[must_use]
pub fn is_reserved_session_activity_name(name: &str) -> bool {
    name == SESSION_ACQUIRE_ACTIVITY_NAME
        || name == SESSION_RELEASE_ACTIVITY_NAME
        || name == SESSION_DROP_RELEASE_ACTIVITY_NAME
}

/// Default session acquisition timeout.
///
/// Bounds how long [`WorkflowContext::create_session`] waits for a worker
/// with a free session slot before failing with
/// [`HarvestError::SessionAcquireTimeout`]. Override via
/// [`SessionOptions::with_acquisition_timeout`].
pub const DEFAULT_SESSION_ACQUISITION_TIMEOUT: std::time::Duration =
    std::time::Duration::from_secs(30);

/// Options for [`WorkflowContext::create_session`] (issue #606).
///
/// # Example
///
/// ```rust,ignore
/// let session = ctx.create_session(
///     SessionOptions::new("gpu-workers").with_acquisition_timeout(Duration::from_secs(60))
/// ).await?;
/// ```
#[derive(Debug, Clone)]
pub struct SessionOptions {
    /// The task queue the session-acquire activity is scheduled on. Member
    /// activities dispatched via [`Session::execute_activity`] default to
    /// this same queue unless their [`crate::info::ActivityInfo`] specifies
    /// its own.
    pub queue: String,
    /// Maximum time to wait for a worker with a free session slot
    /// (`WorkerConfig::max_concurrent_sessions`) before failing with
    /// [`HarvestError::SessionAcquireTimeout`]. Defaults to
    /// [`DEFAULT_SESSION_ACQUISITION_TIMEOUT`].
    pub acquisition_timeout: std::time::Duration,
}

impl SessionOptions {
    /// Session options targeting `queue`, with the default acquisition
    /// timeout ([`DEFAULT_SESSION_ACQUISITION_TIMEOUT`]).
    #[must_use]
    pub fn new(queue: impl Into<String>) -> Self {
        Self {
            queue: queue.into(),
            acquisition_timeout: DEFAULT_SESSION_ACQUISITION_TIMEOUT,
        }
    }

    /// Override the acquisition timeout.
    #[must_use]
    pub const fn with_acquisition_timeout(mut self, timeout: std::time::Duration) -> Self {
        self.acquisition_timeout = timeout;
        self
    }
}

impl Default for SessionOptions {
    /// Targets the `"default"` queue with [`DEFAULT_SESSION_ACQUISITION_TIMEOUT`].
    fn default() -> Self {
        Self::new("default")
    }
}

/// A handle to an open worker session (issue #606) returned by
/// [`WorkflowContext::create_session`].
///
/// Activities dispatched through [`Self::execute_activity`] /
/// [`Self::execute_activity_raw`] always run on the single worker that
/// acquired the session, for its entire lifetime. See the "Fan-out vs worker
/// sessions" decision matrix in the crate docs (issue #524). It says when a
/// session beats a plain activity, a local activity, or claim-check payload
/// offloading.
///
/// Borrows the owning [`WorkflowContext`] for its lifetime, like
/// [`RaceBuilder`]. So a session cannot outlive the workflow function
/// invocation that created it.
///
/// Dropping a session without [`Self::complete`] releases its host slot
/// (issue #2193). This covers a cancelled future, a race loser and a
/// `select!` branch. The release runs at the next suspension. A run that ends
/// first leaves the session to the broken-session scanner.
pub struct Session<'a> {
    pub(super) ctx: &'a WorkflowContext,
    pub(super) id: SessionId,
    pub(super) host_worker_id: String,
    pub(super) queue: String,
    /// Set when [`Self::complete`] has dispatched the release (issue #2193).
    pub(super) settled: bool,
}

impl Drop for Session<'_> {
    /// Releases the session when its owner drops it (issue #2193).
    ///
    /// The release is an activity that no body awaits. It does nothing when:
    ///
    /// - [`Self::complete`] already dispatched the release;
    /// - a panic is unwinding, because the cycle discards its commands;
    /// - the cycle is suspending, because the executor drops the handler
    ///   future at each park and the session stays open;
    /// - history already holds a drop release for the session.
    fn drop(&mut self) {
        // A panicking cycle discards its commands. A lock that the panic
        // poisoned must not abort the process from inside the unwind.
        if self.settled
            || std::thread::panicking()
            || self.ctx.is_suspending()
            || self.ctx.history_released_session(self.id)
        {
            return;
        }
        self.ctx
            .push_drop_release(self.id, self.host_worker_id.clone(), self.queue.clone());
    }
}

impl Session<'_> {
    /// This session's deterministic identity.
    #[must_use]
    pub const fn id(&self) -> SessionId {
        self.id
    }

    /// The worker id hosting this session.
    #[must_use]
    pub fn host_worker_id(&self) -> &str {
        &self.host_worker_id
    }

    /// Execute a typed activity through this session, hard-pinned to the
    /// session's host worker.
    ///
    /// Uses the registered retry policy and start-to-close timeout of `info`.
    /// Uses its registered queue if set, else the session's own queue. That is
    /// the same fallback `execute_activity` makes to `"default"`.
    ///
    /// # Errors
    ///
    /// Returns [`HarvestError::Serialization`] if `input`/the result cannot
    /// be (de)serialized. Returns [`HarvestError::SessionBroken`] if the
    /// session's host worker died or drained before this activity completed.
    /// Propagates all errors from [`Self::execute_activity_raw`].
    pub async fn execute_activity<I, O>(
        &self,
        info: &crate::info::ActivityInfo,
        input: I,
    ) -> HarvestResult<O>
    where
        I: serde::Serialize,
        O: serde::de::DeserializeOwned,
    {
        let json_input = serde_json::to_value(input).map_err(HarvestError::Serialization)?;
        let queue = info.default_queue.unwrap_or(self.queue.as_str());
        let (retry, start_to_close) = self.ctx.activity_call_defaults(info);
        let raw = self
            .ctx
            .execute_activity_raw_full(
                info.name,
                ActivityInput::ready(json_input),
                queue,
                retry,
                start_to_close,
                Some(self.id),
                Some(self.host_worker_id.clone()),
                None,
                false,
            )
            .await
            .map_err(|err| self.broken_session_error(err))?;
        serde_json::from_value(raw).map_err(HarvestError::Serialization)
    }

    /// Execute an untyped activity by name through this session, hard-pinned
    /// to the session's host worker.
    ///
    /// # Errors
    ///
    /// Returns [`HarvestError::SessionBroken`] if the session's host worker
    /// died or drained before this activity completed. Propagates all other
    /// errors from the underlying activity dispatch.
    pub async fn execute_activity_raw(
        &self,
        name: &str,
        input: Value,
        queue: &str,
    ) -> HarvestResult<Value> {
        self.ctx
            .execute_activity_raw_full(
                name,
                ActivityInput::ready(input),
                queue,
                None,
                None,
                Some(self.id),
                Some(self.host_worker_id.clone()),
                None,
                false,
            )
            .await
            .map_err(|err| self.broken_session_error(err))
    }

    /// Rewrites a `SessionBroken`-typed `ActivityFailed` into
    /// [`HarvestError::SessionBroken`], mirroring
    /// [`WorkflowContext::create_session`]'s identical mapping for the
    /// acquire step. Any other error passes through unchanged.
    ///
    /// This is the actually-reachable place where a `SessionBroken` outcome
    /// is first observed (a member-activity or `complete()` failure). The
    /// defensive mapping in `create_session` can never fire, because the
    /// acquire task never carries `session_id`. So the
    /// `harvest.session.acquisition{outcome="broken"}` metric is emitted
    /// here. A guard on `!is_replaying()` stops a replay of the same recorded
    /// failure from incrementing it again.
    fn broken_session_error(&self, err: HarvestError) -> HarvestError {
        match err {
            HarvestError::ActivityFailed {
                error_type, source, ..
            } if error_type == crate::failure::ERROR_TYPE_SESSION_BROKEN => {
                if !self.ctx.is_replaying() {
                    self.ctx.metrics.record_session_acquisition(
                        &self.queue,
                        crate::telemetry::SessionAcquisitionOutcome::Broken,
                    );
                }
                HarvestError::SessionBroken {
                    session_id: self.id,
                    reason: source.to_string(),
                }
            }
            other => other,
        }
    }

    /// End the session, releasing the host worker's session slot.
    ///
    /// Dispatches the internal session-release activity, hard-pinned to the
    /// host (only the host worker can free its own in-process slot).
    /// Idempotent from the workflow's perspective — like any other activity,
    /// a crash-and-replay before this completes safely re-dispatches once.
    ///
    /// # Errors
    ///
    /// Returns [`HarvestError::SessionBroken`] if the host worker died or
    /// drained before the release completed. The broken-session scanner then
    /// still reclaims the slot.
    ///
    /// Dropping the returned future before the dispatch returns releases the
    /// session on drop (issue #2193). Any result of the dispatch, an error
    /// included, settles the session.
    pub async fn complete(mut self) -> HarvestResult<()> {
        let released = self
            .ctx
            .execute_activity_raw_full(
                SESSION_RELEASE_ACTIVITY_NAME,
                ActivityInput::ready(Value::from(self.id.to_string())),
                &self.queue,
                None,
                None,
                Some(self.id),
                Some(self.host_worker_id.clone()),
                None,
                false,
            )
            .await;
        // A drop of this future before this point releases the session.
        self.settled = true;
        released.map_err(|err| self.broken_session_error(err))?;
        Ok(())
    }
}
