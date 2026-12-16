//! Activity heartbeats and the automatic heartbeat guard.

use super::cancellation::NO_HEARTBEAT_FLUSHER_REASON;
use crate::context::ActivityContext;
use crate::error::HarvestError;

/// A heartbeat payload and the time the activity sent it (issue #1788).
///
/// The sender takes the time. A busy runtime can run the flush loop late. A
/// time taken there would make a stale heartbeat look new.
#[doc(hidden)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StampedHeartbeat {
    /// The heartbeat payload.
    pub details: serde_json::Value,
    /// When the activity sent the heartbeat, by the monotonic clock. The
    /// flush writes the database clock minus the age of this time.
    pub sent_order: std::time::Instant,
    /// The stamp order. Each stamp takes the next value of one counter, so
    /// two stamps never tie. The flusher keeps the heartbeat with the
    /// highest value.
    pub sequence: u64,
}

/// The next [`StampedHeartbeat::sequence`] (issue #1788).
static NEXT_HEARTBEAT_SEQUENCE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

impl StampedHeartbeat {
    /// Stamp `details` with the current time.
    #[must_use]
    pub fn now(details: serde_json::Value) -> Self {
        Self {
            details,
            sent_order: std::time::Instant::now(),
            sequence: NEXT_HEARTBEAT_SEQUENCE.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
        }
    }
}

impl From<serde_json::Value> for StampedHeartbeat {
    fn from(details: serde_json::Value) -> Self {
        Self::now(details)
    }
}

/// Where [`ActivityContext::heartbeat`] sends a payload.
#[derive(Debug, Clone)]
pub enum HeartbeatSink {
    /// A channel of bare payloads, for tests.
    Plain(tokio::sync::mpsc::Sender<serde_json::Value>),
    /// A channel of stamped payloads, for an embedded backend. The receiver
    /// reads the send time, so a late drain does not make a heartbeat look new.
    Timed(tokio::sync::mpsc::Sender<StampedHeartbeat>),
    /// The worker's flusher. Each payload carries its send time.
    #[cfg(feature = "db")]
    Stamped(crate::heartbeat::HeartbeatSlot),
}

impl HeartbeatSink {
    /// Send `details`. Returns `false` when the receiver is gone.
    async fn send(&self, details: serde_json::Value) -> bool {
        match self {
            Self::Plain(tx) => tx.send(details).await.is_ok(),
            Self::Timed(tx) => tx.send(StampedHeartbeat::now(details)).await.is_ok(),
            #[cfg(feature = "db")]
            Self::Stamped(slot) => slot.send(StampedHeartbeat::now(details)),
        }
    }
}

impl From<tokio::sync::mpsc::Sender<serde_json::Value>> for HeartbeatSink {
    fn from(tx: tokio::sync::mpsc::Sender<serde_json::Value>) -> Self {
        Self::Plain(tx)
    }
}

impl From<tokio::sync::mpsc::Sender<StampedHeartbeat>> for HeartbeatSink {
    fn from(tx: tokio::sync::mpsc::Sender<StampedHeartbeat>) -> Self {
        Self::Timed(tx)
    }
}

#[cfg(feature = "db")]
impl From<crate::heartbeat::HeartbeatSlot> for HeartbeatSink {
    fn from(slot: crate::heartbeat::HeartbeatSlot) -> Self {
        Self::Stamped(slot)
    }
}

/// RAII guard returned by [`ActivityContext::start_auto_heartbeat`] /
/// [`ActivityContext::start_auto_heartbeat_default`] (issue #682).
///
/// Owns the background ticker task that periodically re-sends the activity's
/// last heartbeat payload. So the heartbeat-timeout scanner does not reclaim
/// an activity that progresses but does not ping manually.
///
/// Dropping the guard stops the ticker, typically when the handler returns.
/// The activity's own cancellation token is a *parent* of the ticker's token.
/// So cancelling the activity also stops the ticker, and the guard does not
/// swallow the cancellation. The handler still observes it through
/// [`ActivityContext::is_cancelled`] / [`ActivityContext::check_cancellation`].
#[must_use = "binding the guard to `_` drops it immediately and stops the auto-heartbeat; bind it to a named local like `let _guard = ...`"]
pub struct AutoHeartbeatGuard {
    /// Child of the activity's cancellation token; cancelled on drop.
    stop: tokio_util::sync::CancellationToken,
    /// The spawned ticker task.
    handle: tokio::task::JoinHandle<()>,
}

impl Drop for AutoHeartbeatGuard {
    fn drop(&mut self) {
        self.stop.cancel();
        self.handle.abort();
    }
}

impl AutoHeartbeatGuard {
    /// Test-only: consume the guard and extract its ticker `JoinHandle`
    /// **without** running [`Drop`] (which would `abort()` the task).
    ///
    /// Proves that the ticker exits *cleanly*. Awaiting the returned handle
    /// yields `Ok(())` when a closed heartbeat channel makes the loop `break`.
    /// It yields a `JoinError` only if the task panicked. This is stronger than
    /// `JoinHandle::is_finished()`, which is also `true` for a task that
    /// panicked.
    #[cfg(any(test, feature = "testing"))]
    #[must_use]
    pub fn into_join_handle(self) -> tokio::task::JoinHandle<()> {
        let md = std::mem::ManuallyDrop::new(self);
        // SAFETY: `md` is a `ManuallyDrop`, so `Drop for AutoHeartbeatGuard`
        // (which would `handle.abort()`) never runs, and each field is moved out
        // exactly once — no double-free. The abort is deliberately bypassed so
        // the ticker can terminate on its own via the closed channel.
        let handle = unsafe { std::ptr::read(&raw const md.handle) };
        // Dropping the `stop` token does NOT cancel it (only `.cancel()` does),
        // so the ticker still exits only via the closed channel, as intended.
        let stop = unsafe { std::ptr::read(&raw const md.stop) };
        drop(stop);
        handle
    }
}

impl ActivityContext {
    /// Return the heartbeat payload durably persisted by the previous attempt.
    ///
    /// This is a snapshot captured before the current attempt starts. Heartbeats
    /// sent by the current attempt become visible only to a later retry attempt,
    /// after the heartbeat flusher successfully writes them to Postgres.
    ///
    /// A stored JSON `null` checkpoint reads as no checkpoint (`Ok(None)`). A
    /// liveness-only auto-heartbeat (issue #682) persists `null` when it pings
    /// before any manual `ctx.heartbeat(..)`. That ping must never mask or
    /// corrupt a real checkpoint on a later retry (issue #151).
    ///
    /// # Errors
    ///
    /// - [`HarvestError::Serialization`] if the stored payload does not
    ///   deserialize into `T`.
    /// - [`HarvestError::Config`] for local activities, which do not support
    ///   heartbeating.
    pub fn heartbeat_details<T: serde::de::DeserializeOwned>(
        &self,
    ) -> crate::HarvestResult<Option<T>> {
        if let Some(reason) = self.heartbeat_unsupported_reason {
            return Err(HarvestError::Config(reason.into()));
        }

        match self.heartbeat_details.clone() {
            None | Some(serde_json::Value::Null) => Ok(None),
            Some(v) => serde_json::from_value(v)
                .map(Some)
                .map_err(HarvestError::from),
        }
    }

    /// Send a heartbeat to signal the activity is still running.
    ///
    /// The `details` payload is serialized to JSON and forwarded to the worker's
    /// heartbeat loop, which batches writes to the database. On retry, the last
    /// successfully flushed payload from the previous attempt is available via
    /// [`Self::heartbeat_details`]. Always check the return value — an
    /// `Err(ActivityCancelled)` means the owning workflow was cancelled and the
    /// activity should wind down promptly.
    ///
    /// A payload nested more than [`MAX_PAYLOAD_DEPTH`](crate::payload_depth::MAX_PAYLOAD_DEPTH)
    /// levels is dropped with a warning (issue #2225). This call still returns
    /// `Ok`. The flush then refreshes the heartbeat time only, so the activity
    /// stays alive and the previous checkpoint stays.
    ///
    /// Within a single attempt, heartbeat payloads are last-write-wins and are
    /// not read back through this context. Call [`Self::heartbeat_details`] at
    /// the start of a later retry attempt to resume from the prior checkpoint.
    ///
    /// ## Examples
    ///
    /// ```rust
    /// use autumn_harvest::context::ActivityContext;
    /// use autumn_harvest::HarvestResult;
    ///
    /// # async fn download_file(ctx: &ActivityContext) -> HarvestResult<()> {
    /// for chunk in 0..100 {
    ///     // Downloading...
    ///
    ///     // Heartbeat with current progress; exit early on cancellation.
    ///     ctx.heartbeat(serde_json::json!({"progress": chunk})).await?;
    /// }
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// - [`HarvestError::ActivityCancelled`] if the cancellation token has been
    ///   triggered, the owning workflow execution has reached a cancelling or
    ///   terminal state, or the heartbeat channel is closed.
    /// - [`HarvestError::Serialization`] if `details` fails to serialize.
    /// - [`HarvestError::Config`] for local activities, which do not support
    ///   heartbeating.
    pub async fn heartbeat(&self, details: impl serde::Serialize) -> crate::HarvestResult<()> {
        // Check cancellation first -- fast path.
        if self.cancel.is_cancelled() {
            return Err(HarvestError::ActivityCancelled(
                "activity cancelled via cancellation token".into(),
            ));
        }

        #[cfg(feature = "db")]
        self.check_durable_cancellation().await?;

        if let Some(reason) = self.heartbeat_unsupported_reason {
            return Err(HarvestError::Config(reason.into()));
        }

        let payload = serde_json::to_value(details)?;

        // The auto-heartbeat ticker (issue #682) re-sends the payload in this
        // cell as a liveness ping (last-write-wins). Record it even when no
        // guard is active. The std Mutex is never held across the `.await`.
        *self
            .last_heartbeat_payload
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(payload.clone());

        let Some(ref tx) = self.heartbeat_tx else {
            return Ok(());
        };
        if !tx.send(payload).await {
            return Err(HarvestError::ActivityCancelled(
                "activity cancelled: heartbeat channel closed".into(),
            ));
        }

        Ok(())
    }

    /// Start a background auto-heartbeat that keeps this activity alive without
    /// manual `ctx.heartbeat(...)` calls (issue #682).
    ///
    /// A ticker re-sends the most recent heartbeat payload every `interval`.
    /// With no payload yet, it sends a `null` liveness ping. So the
    /// heartbeat-timeout scanner does not reclaim a long, progressing activity.
    /// Bind the returned [`AutoHeartbeatGuard`] **to a named local**. Binding
    /// it to `_` drops it at once and stops the ticker:
    ///
    /// ```rust,ignore
    /// #[activity(heartbeat_timeout = "30s")]
    /// async fn crunch(ctx: &ActivityContext, job: Job) -> Result<Report, String> {
    ///     let _guard = ctx.start_auto_heartbeat(std::time::Duration::from_secs(10))
    ///         .map_err(|e| e.to_string())?;
    ///     // ... long CPU/IO work; no manual heartbeat needed ...
    ///     Ok(report)
    /// }
    /// ```
    ///
    /// The ticker stops in three cases. The guard drops, typically when the
    /// handler returns. The activity's cancellation token fires, because the
    /// ticker's token is a *child* of it. Or the heartbeat channel closes.
    /// The guard cancels only its own child token. So the handler still sees
    /// an activity cancellation through [`Self::is_cancelled`] /
    /// [`Self::check_cancellation`].
    ///
    /// The re-sent payload is last-write-wins. The ping carries the value last
    /// passed to [`Self::heartbeat`], or the previous attempt's durable
    /// checkpoint. So an auto-heartbeat never clobbers a checkpoint that
    /// [`Self::heartbeat_details`] reads on a later retry.
    ///
    /// Choose an `interval` **strictly less than** the configured
    /// `heartbeat_timeout` — an `interval >= heartbeat_timeout` lets the window
    /// elapse between pings and silently fails to protect the activity. Prefer
    /// [`Self::start_auto_heartbeat_default`], which derives a safe
    /// `heartbeat_timeout / 3`.
    ///
    /// A second call on the same context spawns an independent ticker. That is
    /// harmless, because the extra pings are idempotent liveness signals. Each
    /// guard stops only its own ticker.
    ///
    /// A leaked guard cannot outlive the activity dispatch. The ticker runs on
    /// a *child* of the activity's cancellation token. So the worker's
    /// activity-completion cancellation stops it, dropped guard or not.
    ///
    /// # Liveness tradeoff
    ///
    /// Auto-heartbeat keeps a *progressing-but-not-manually-pinging* activity
    /// alive, but it necessarily weakens heartbeat-based wedge detection: a
    /// live-but-deadlocked future will keep emitting liveness pings too. The
    /// independent `start_to_close` / `schedule_to_close` timeouts remain the
    /// hard wedge ceiling. Heartbeats do not affect them. Pair auto-heartbeat
    /// with a `start_to_close` for a guaranteed upper bound on runtime.
    ///
    /// # Errors
    ///
    /// - [`HarvestError::Config`] if this context does not support heartbeats
    ///   (a local activity, or a context with no heartbeat flusher attached).
    /// - [`HarvestError::Config`] if the activity has no `heartbeat_timeout`.
    ///   The timeout scanner would never check the pings, so the
    ///   auto-heartbeat would be a silent no-op. Configure
    ///   `#[activity(heartbeat_timeout = "..")]`, or remove the call.
    pub fn start_auto_heartbeat(
        &self,
        interval: std::time::Duration,
    ) -> crate::HarvestResult<AutoHeartbeatGuard> {
        // Reject on local / no-flusher contexts up front (covers both the local
        // activity reason and the missing-flusher reason).
        if let Some(reason) = self.heartbeat_unsupported_reason {
            return Err(HarvestError::Config(reason.into()));
        }

        if self.heartbeat_timeout.is_none() {
            return Err(HarvestError::Config(
                "start_auto_heartbeat requires the activity to have a heartbeat_timeout \
                 configured; without one the liveness pings are never checked. Configure \
                 #[activity(heartbeat_timeout = \"..\")] or remove the auto-heartbeat call."
                    .into(),
            ));
        }

        // A zero-period `tokio::time::interval` panics; clamp defensively.
        let interval = interval.max(std::time::Duration::from_millis(1));

        // The unsupported-reason gate above guarantees a flusher is attached;
        // guard defensively regardless.
        let Some(tx) = self.heartbeat_tx.clone() else {
            return Err(HarvestError::Config(NO_HEARTBEAT_FLUSHER_REASON.into()));
        };

        let cell = std::sync::Arc::clone(&self.last_heartbeat_payload);
        let stop = self.cancel.child_token();
        let ticker_stop = stop.clone();

        let handle = tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval);
            // The first `tick()` completes immediately; an early liveness ping
            // is harmless.
            loop {
                tokio::select! {
                    biased;
                    () = ticker_stop.cancelled() => break,
                    _ = ticker.tick() => {
                        let payload = {
                            let guard = cell
                                .lock()
                                .unwrap_or_else(std::sync::PoisonError::into_inner);
                            guard.clone().unwrap_or(serde_json::Value::Null)
                        };
                        // Channel closed => the flusher is gone; stop silently
                        // (never panic).
                        if !tx.send(payload).await {
                            break;
                        }
                    }
                }
            }
        });

        Ok(AutoHeartbeatGuard { stop, handle })
    }

    /// Start a background auto-heartbeat whose tick interval is derived from the
    /// activity's configured `heartbeat_timeout` (issue #682).
    ///
    /// Uses `heartbeat_timeout / 3` as the interval — frequent enough that a
    /// single missed flush never trips the timeout, without excessive writes.
    /// Equivalent to `ctx.start_auto_heartbeat(heartbeat_timeout / 3)`. See
    /// [`Self::start_auto_heartbeat`] for the full contract: cancellation,
    /// last-write-wins, and the
    /// [`Liveness tradeoff`](Self::start_auto_heartbeat#liveness-tradeoff).
    /// Auto-heartbeat weakens heartbeat-based wedge detection. Pair it with a
    /// `start_to_close` ceiling for a guaranteed runtime upper bound.
    ///
    /// ```rust,ignore
    /// #[activity(heartbeat_timeout = "30s")]
    /// async fn crunch(ctx: &ActivityContext, job: Job) -> Result<Report, String> {
    ///     let _guard = ctx.start_auto_heartbeat_default().map_err(|e| e.to_string())?;
    ///     // ... long work; heartbeats happen automatically every ~10s ...
    ///     Ok(report)
    /// }
    /// ```
    ///
    /// # Errors
    ///
    /// - [`HarvestError::Config`] if this context does not support heartbeats
    ///   (a local activity, or a context with no heartbeat flusher attached).
    /// - [`HarvestError::Config`] if no `heartbeat_timeout` is configured, so
    ///   there is nothing to derive the interval from. Use
    ///   [`Self::start_auto_heartbeat`] with an explicit interval, or configure
    ///   `#[activity(heartbeat_timeout = "..")]`.
    pub fn start_auto_heartbeat_default(&self) -> crate::HarvestResult<AutoHeartbeatGuard> {
        // Reject local / no-flusher contexts first, so the message matches the
        // heartbeat-unsupported reason rather than the missing-timeout reason.
        if let Some(reason) = self.heartbeat_unsupported_reason {
            return Err(HarvestError::Config(reason.into()));
        }

        let Some(timeout) = self.heartbeat_timeout else {
            return Err(HarvestError::Config(
                "start_auto_heartbeat_default requires a configured heartbeat_timeout to \
                 derive the tick interval; none is set. Use start_auto_heartbeat(interval) \
                 with an explicit interval, or configure #[activity(heartbeat_timeout=\"..\")]."
                    .into(),
            ));
        };

        let interval = (timeout / 3).max(std::time::Duration::from_millis(1));
        self.start_auto_heartbeat(interval)
    }

    /// Keep this activity alive after a drain cancel (issue #1813).
    ///
    /// The drain cancel stops the auto-heartbeat ticker and fails each manual
    /// heartbeat. A handler that ignores the cancel keeps its claim. Without
    /// pings, the heartbeat-timeout scanner fails the task, and a retry then
    /// runs next to the live handler.
    ///
    /// This future re-sends the last payload at `heartbeat_timeout / 3`, as
    /// [`Self::start_auto_heartbeat_default`] does. The checkpoint therefore
    /// does not change. It never completes. Without a heartbeat timeout or a
    /// flusher, it only pends. The `start_to_close` ceiling still applies.
    #[cfg(feature = "db")]
    pub(crate) async fn keep_alive_after_drain(&self) -> std::convert::Infallible {
        let (Some(timeout), Some(tx)) = (self.heartbeat_timeout, self.heartbeat_tx.as_ref()) else {
            return std::future::pending().await;
        };
        let mut ticker =
            tokio::time::interval((timeout / 3).max(std::time::Duration::from_millis(1)));
        loop {
            ticker.tick().await;
            let payload = self
                .last_heartbeat_payload
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone()
                .unwrap_or(serde_json::Value::Null);
            if !tx.send(payload).await {
                return std::future::pending().await;
            }
        }
    }
}
