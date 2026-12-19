//! Mutex bookkeeping, suspension and the resident cycle.

use crate::context::WorkflowContext;
use crate::context::command::WorkflowCommand;
use crate::context::mutex_handle::MutexHandle;
use crate::context::state::ResidentDelta;

impl WorkflowContext {
    // ── Durable mutex (issue #691) ───────────────────────────────────────────

    /// Obtain a handle to a durable mutex key.
    ///
    /// Call [`MutexHandle::acquire`] on the returned handle to durably suspend
    /// the workflow until it holds exclusive access to `key`. Mutex coordination
    /// is shard-local (contending workflows must resolve to the same shard) and
    /// non-reentrant — see [`MutexHandle::acquire`].
    pub fn mutex(&self, key: impl Into<String>) -> MutexHandle<'_> {
        MutexHandle {
            context: self,
            key: key.into(),
        }
    }

    /// Whether this workflow currently holds the durable mutex `key` (issue #691).
    ///
    /// Reconstructed each decision cycle from `MutexGranted` history matches, so
    /// it is replay-stable. Consulted by [`MutexHandle::acquire`] to reject a
    /// non-reentrant re-acquire with [`HarvestError::MutexSelfDeadlock`].
    #[must_use]
    pub fn holds_mutex(&self, key: &str) -> bool {
        self.held_mutex_keys
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .contains(key)
    }

    /// Record that this workflow now holds the durable mutex `key`
    /// (issue #691). Called by [`MutexHandle::acquire`] on a `MutexGranted`
    /// history match.
    pub(in crate::context) fn insert_held_mutex(&self, key: &str) {
        self.held_mutex_keys
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(key.to_string());
    }

    /// Record that this workflow no longer holds the durable mutex `key`
    /// (issue #691). Called by [`MutexGuard`]'s release path.
    pub(in crate::context) fn remove_held_mutex(&self, key: &str) {
        self.held_mutex_keys
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(key);
    }

    /// Mark whether the current decision cycle is suspending (parking) rather
    /// than completing (issue #691).
    ///
    /// The executor's suspension arm sets it to `true` *before* it drops the
    /// handler future and any [`MutexGuard`] held across the suspension. So a
    /// guard dropped merely because the holder parked withholds its
    /// `ReleaseMutex`. The lock stays held under the still-parked holder.
    pub(crate) fn set_suspending(&self, suspending: bool) {
        self.suspending
            .store(suspending, std::sync::atomic::Ordering::SeqCst);
    }

    /// Whether the current decision cycle is suspending (issue #691). Read by a
    /// [`MutexGuard`]'s `Drop` to decide whether to withhold its release.
    pub(crate) fn is_suspending(&self) -> bool {
        self.suspending.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Returns why this context cannot stay resident, or `None` (issue #1798).
    ///
    /// A resident workflow resumes its parked future with new results. A
    /// warm decision must then equal a cold replay. Each state below can make
    /// a cold replay read the new events in a way that a parked future cannot:
    ///
    /// - An open `ctx.race()` settles by a winner marker and cancels losers.
    /// - A held park token resolves only by a replay match.
    /// - A push signal handler runs inside history matching.
    /// - A held mutex depends on the suspension flag of each cycle.
    /// - A cancel request, a non-determinism record or a strict, canary or
    ///   test-clock context changes how replay reads events.
    /// - Unread history means that the cursor is not at the live frontier.
    ///
    /// The result is the miss reason of the `harvest.workflow.resident`
    /// counter (issue #2007).
    ///
    /// # Panics
    ///
    /// Panics if an internal mutex is poisoned.
    pub(crate) fn resident_blocker(&self) -> Option<crate::telemetry::ResidentOutcome> {
        use crate::telemetry::ResidentOutcome;
        if self.has_open_race() {
            return Some(ResidentOutcome::Race);
        }
        if !self
            .held_mutex_keys
            .lock()
            .expect("held_mutex_keys lock poisoned")
            .is_empty()
        {
            return Some(ResidentOutcome::Mutex);
        }
        if self.parks.is_held()
            || self.strict_replay
            || self.canary_mode
            || self.cancellation_reason.is_some()
        {
            return Some(ResidentOutcome::Blocked);
        }
        #[cfg(any(test, feature = "testing"))]
        if self.timer_clock_elapsed_secs.is_some() {
            return Some(ResidentOutcome::Blocked);
        }
        if !self
            .signal_registry
            .lock()
            .expect("signal_registry lock poisoned")
            .list_names()
            .is_empty()
        {
            return Some(ResidentOutcome::Blocked);
        }
        if self
            .nd_details
            .lock()
            .expect("nd_details lock poisoned")
            .is_some()
            || self
                .deferred_nd_error
                .lock()
                .expect("deferred_nd_error lock poisoned")
                .is_some()
        {
            return Some(ResidentOutcome::Blocked);
        }
        if self
            .matcher
            .lock()
            .expect("matcher lock poisoned")
            .has_buffered_history()
        {
            return Some(ResidentOutcome::Blocked);
        }
        None
    }

    /// Starts the next cycle of a resident workflow (issue #1798).
    ///
    /// A cold cycle builds a new context. A resident cycle reuses this one,
    /// so it resets the state that a new context starts with:
    ///
    /// - The suspension flag, so that a mutex guard drop releases again.
    /// - The per-cycle log and progress counters.
    ///
    /// It also appends `delta` to the matcher as consumed events. The replay
    /// position, the history length and the history scans then match a cold
    /// replay. The call ordinals and sequence counters keep their values. A
    /// replay from the top counts up to the same values. A lent matcher
    /// takes the events of [`ResidentDelta::Lent`] and makes no copy.
    ///
    /// Last, it queues `waits`: the commands that park unresolved activities
    /// of a join again (issue #2008). A cold replay emits the same commands.
    /// A cycle with waits is speculative until [`Self::end_speculation`].
    ///
    /// # Panics
    ///
    /// Panics if the matcher mutex is poisoned.
    #[cfg_attr(not(any(feature = "db", feature = "testing")), allow(dead_code))] // Resident paths need the worker or the test harness.
    pub(crate) fn begin_resident_cycle(
        &self,
        delta: ResidentDelta<'_>,
        waits: Vec<WorkflowCommand>,
    ) {
        self.set_suspending(false);
        self.log_commands_queued
            .store(0, std::sync::atomic::Ordering::Relaxed);
        self.progress_local_index
            .store(0, std::sync::atomic::Ordering::Relaxed);
        self.durable_progress_queued
            .store(0, std::sync::atomic::Ordering::Relaxed);
        crate::cancellation_scope::drop_resolved_members(
            &mut self.live_scopes.lock().expect("live scopes lock poisoned"),
            delta.events(),
        );
        {
            let mut matcher = self.matcher.lock().expect("matcher lock poisoned");
            match delta {
                ResidentDelta::Copied(events) => matcher.append_consumed(events),
                ResidentDelta::Lent(events) => matcher.append_consumed_owned(events),
            }
        }
        // The last cycle persisted its commands, so no undo entry applies now.
        self.timer_undo
            .lock()
            .expect("timer_undo lock poisoned")
            .clear();
        self.speculative
            .store(!waits.is_empty(), std::sync::atomic::Ordering::SeqCst);
        self.speculation_read_position
            .store(false, std::sync::atomic::Ordering::SeqCst);
        // Reserve room for every wait, so the pushes do not regrow the
        // buffer (issue #3166).
        self.commands
            .lock()
            .expect("commands lock poisoned")
            .reserve(waits.len());
        for wait in waits {
            self.push_command(wait);
        }
    }

    /// Records a read of the replay position in a speculative cycle.
    ///
    /// A warm cycle with re-parked siblings consumed the whole delta, but a
    /// cold replay can stop its cursor at a sibling command (issue #2008).
    /// So such a read can differ, and the resume must decline. Returns
    /// whether the cycle is speculative.
    pub(super) fn note_position_read(&self) -> bool {
        let speculative = self.speculative.load(std::sync::atomic::Ordering::SeqCst);
        if speculative {
            self.speculation_read_position
                .store(true, std::sync::atomic::Ordering::SeqCst);
        }
        speculative
    }

    /// Ends a speculative cycle (issue #2008). Returns whether it read the
    /// replay position.
    #[cfg_attr(not(any(feature = "db", feature = "testing")), allow(dead_code))] // Resident paths need the worker or the test harness.
    pub(crate) fn end_speculation(&self) -> bool {
        self.speculative
            .store(false, std::sync::atomic::Ordering::SeqCst);
        self.speculation_read_position
            .swap(false, std::sync::atomic::Ordering::SeqCst)
    }

    /// Whether a non-blocking signal claim probed `signal_name` with a scan
    /// that reached the end of history (issue #1798). A resident workflow
    /// must not resume a wait for such a signal.
    ///
    /// # Panics
    ///
    /// Panics if the matcher mutex is poisoned.
    pub(crate) fn signal_probed_at_frontier(&self, signal_name: &str) -> bool {
        self.matcher
            .lock()
            .expect("matcher lock poisoned")
            .signal_probed_at_frontier(signal_name)
    }
}
