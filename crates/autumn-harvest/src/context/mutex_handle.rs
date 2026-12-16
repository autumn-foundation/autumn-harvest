//! The workflow mutex handle and its guard.

use super::WorkflowContext;
use super::command::WorkflowCommand;
use crate::error::{HarvestError, HarvestResult};
use tokio::sync::oneshot;

// ---------------------------------------------------------------------------
// ctx.mutex() — durable mutual-exclusion lock (issue #691)
// ---------------------------------------------------------------------------

/// A handle to a durable mutex key, returned by [`WorkflowContext::mutex`]
/// (issue #691).
///
/// Call [`acquire`](Self::acquire) to durably suspend the workflow until it
/// holds exclusive access to the key. Borrows the [`WorkflowContext`] for the
/// handle's lifetime.
#[must_use = "a mutex handle does nothing until `.acquire()` is called"]
pub struct MutexHandle<'a> {
    pub(super) context: &'a WorkflowContext,
    pub(super) key: String,
}

impl<'a> MutexHandle<'a> {
    /// The lock key this handle targets.
    #[must_use]
    pub fn key(&self) -> &str {
        &self.key
    }

    /// Durably acquire the lock, suspending until this workflow holds it.
    ///
    /// Returns a [`MutexGuard`] that holds the lock for its scope. The lock is
    /// released when the guard drops, on [`MutexGuard::release`], or when the
    /// holder reaches a terminal state. The worker and terminal release wiring
    /// lands in a later milestone.
    ///
    /// Non-reentrant: re-acquiring a key this workflow already holds returns
    /// [`HarvestError::MutexSelfDeadlock`] **synchronously**. The check runs
    /// *before* any history match. So a self-deadlock never hangs, and it gives
    /// the same typed error on the live frontier and on replay (issue #691).
    ///
    /// # Errors
    ///
    /// - [`HarvestError::MutexSelfDeadlock`] if the workflow already holds `key`.
    /// - [`HarvestError::Config`] inside a cancellation scope (issue #1984).
    /// - [`HarvestError::NonDeterministic`] if recorded history diverges from the
    ///   expected `MutexGranted` for this key.
    pub async fn acquire(self) -> HarvestResult<MutexGuard<'a>> {
        use crate::replay::MutexGrantMatch;

        // Check self-deadlock FIRST, before any positional history match. A
        // caught self-deadlock then gives the SAME typed error on the live
        // frontier and on replay. Otherwise it parks on the live frontier but
        // diverges on the resumed drive (issue #691).
        if self.context.holds_mutex(&self.key) {
            return Err(HarvestError::MutexSelfDeadlock {
                key: self.key.clone(),
            });
        }

        // Issue #1984: a cancelled scope drops a parked acquire. Its waiter
        // row then stays at the head of the FIFO queue and blocks the key.
        // So a scope cannot acquire a mutex.
        self.context
            .reject_in_cancellable_scope(&format!("ctx.mutex({}).acquire()", self.key))?;

        match self
            .context
            .match_history(|m| m.match_mutex_granted(&self.key))
        {
            // Already granted in recorded history (replay / resume): rebuild the
            // held-set entry and hand back a guard. No command is pushed.
            MutexGrantMatch::Granted { lock_seq, .. } => {
                self.context.insert_held_mutex(&self.key);
                Ok(MutexGuard {
                    context: self.context,
                    key: self.key,
                    lock_seq,
                    released: false,
                })
            }
            // First live call (or a re-park): suspend on the acquire command.
            // The resumed drive recovers the granted `lock_seq` from the
            // appended `MutexGranted` event. This channel is only a suspension
            // signal. So this future parks here, and the executor re-drives the
            // workflow from history. The `Granted` arm above then returns the
            // guard, like the inline-resolve park of `await_external_workflow`.
            MutexGrantMatch::NoMatch => {
                self.context
                    .check_strict_replay_no_match(&format!("AcquireMutex({})", self.key))?;
                let (tx, rx) = oneshot::channel();
                self.context.push_command(WorkflowCommand::AcquireMutex {
                    key: self.key.clone(),
                    result_tx: tx,
                });
                let _ = rx.await;
                self.context
                    .park_forever::<HarvestResult<MutexGuard<'a>>>()
                    .await
            }
            MutexGrantMatch::Diverged {
                expected,
                actual,
                event_index,
            } => Err(self.context.nd_error(
                format!("mutex grant mismatch: expected {expected}, got {actual}"),
                event_index,
                Some(expected),
                Some(actual),
            )),
        }
    }
}

/// An RAII guard proving the workflow holds a durable mutex (issue #691).
///
/// Dropping the guard at scope exit releases the lock: it pushes a
/// [`WorkflowCommand::ReleaseMutex`]. The exception is a workflow that is
/// suspending across the guard's lifetime. The release is then withheld, so
/// the lock stays held under the parked holder (see
/// [`WorkflowContext::is_suspending`]). Call [`release`](Self::release) to
/// release before the lexical scope ends.
#[must_use = "dropping the guard releases the lock; hold it for the critical section"]
pub struct MutexGuard<'a> {
    context: &'a WorkflowContext,
    key: String,
    lock_seq: i64,
    /// Set once the release has been resolved so `Drop` never double-releases
    /// after an explicit [`release`](Self::release).
    released: bool,
}

impl MutexGuard<'_> {
    /// The lock key this guard holds.
    #[must_use]
    pub fn key(&self) -> &str {
        &self.key
    }

    /// The fencing token (`lock_seq`) minted for this grant.
    #[must_use]
    pub const fn lock_seq(&self) -> i64 {
        self.lock_seq
    }

    /// Release the lock explicitly, consuming the guard.
    ///
    /// Equivalent to dropping the guard at end of scope, but lets the workflow
    /// release before the critical section's lexical scope ends. The `Drop` that
    /// follows is a no-op (the release has already been resolved).
    pub fn release(mut self) {
        self.do_release();
    }

    /// Resolve the release: push exactly one `ReleaseMutex` command and drop
    /// the held-set entry. The exception is a workflow that is suspending
    /// across this guard. The lock must then stay held under the parked
    /// holder, by the timeout-guard contract. The `released` flag makes this
    /// idempotent.
    fn do_release(&mut self) {
        if self.released {
            return;
        }
        self.released = true;
        // Withhold the release while the holder is merely suspending; the lock
        // stays held across the park (issue #691 timeout-guard contract). The
        // guard is reconstructed on the next decision cycle, where
        // `match_mutex_granted` re-matches the recorded `MutexGranted`.
        if self.context.is_suspending() {
            return;
        }
        self.context.remove_held_mutex(&self.key);
        self.context.push_command(WorkflowCommand::ReleaseMutex {
            key: self.key.clone(),
            lock_seq: self.lock_seq,
        });
    }
}

impl Drop for MutexGuard<'_> {
    fn drop(&mut self) {
        self.do_release();
    }
}
