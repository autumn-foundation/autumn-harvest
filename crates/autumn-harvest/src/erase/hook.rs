//! The erasure hooks (issue #3047).
//!
//! An embedder can hold a copy of a payload outside Harvest. The agent
//! crate keeps a remote before-image in a third-party system, for example.
//! Harvest erasure does not reach such a copy, so an erasure hook deletes
//! it.
//!
//! - Each entry point of [`erase`](super) runs every registered hook once
//!   for each execution node, before it tombstones that node. The hook
//!   then still reads the payloads that name the copy.
//! - The hook gets refs only: the connection of the erase transaction and
//!   the execution id. It reads what it needs itself, inside that
//!   transaction, so it reads the exact rows that the erasure scrubs.
//! - A hook reports each copy that it could not delete as a failure text.
//!   The erasure goes on, and each text joins
//!   [`EraseOutcome::failures`](super::EraseOutcome::failures). So the
//!   Harvest copies go, and the response names the copy that stays.
//! - A hook error is a failure of the transaction, such as a failed read.
//!   The whole erasure fails and changes nothing, so a retry is safe.
//!
//! The hooks are process-wide, because the entry points take a connection
//! and no registry. A process that runs the erase route must register the
//! hook. A hook that the process does not hold does not run.

use std::fmt::Debug;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use diesel_async::AsyncPgConnection;

use crate::error::HarvestResult;
use crate::types::ExecutionId;

/// The future of one hook run: the failure texts of the copies that it
/// could not delete.
pub type HookFuture<'a> = Pin<Box<dyn Future<Output = HarvestResult<Vec<String>>> + Send + 'a>>;

/// A step that runs before the erasure tombstones one execution node
/// (issue #3047).
pub trait ErasureHook: Send + Sync + Debug {
    /// Delete the copies outside Harvest that the payloads of `exec` name.
    ///
    /// `conn` is the connection of the erase transaction. The payloads are
    /// not yet tombstoned there. The hook must not write through it.
    ///
    /// Return one failure text for each copy that stays. A text holds no
    /// payload, only refs such as a locator that holds no secret.
    ///
    /// # Errors
    ///
    /// Returns an error when the hook cannot tell which copies exist, such
    /// as a failed read. The erasure then fails as a whole.
    fn before_scrub<'a>(
        &'a self,
        conn: &'a mut AsyncPgConnection,
        exec: ExecutionId,
    ) -> HookFuture<'a>;
}

/// The registered hooks, each with its id.
static HOOKS: Mutex<Vec<(u64, Arc<dyn ErasureHook>)>> = Mutex::new(Vec::new());

/// The id of the next registered hook.
static NEXT_HOOK: AtomicU64 = AtomicU64::new(0);

/// The registration of one hook. Dropping it removes the hook.
///
/// Keep it for the life of the process with
/// [`keep`](ErasureHookHandle::keep).
#[derive(Debug)]
#[must_use = "dropping the handle removes the hook"]
pub struct ErasureHookHandle {
    id: u64,
}

impl ErasureHookHandle {
    /// Keep the hook for the life of the process.
    pub const fn keep(self) {
        std::mem::forget(self);
    }
}

impl Drop for ErasureHookHandle {
    fn drop(&mut self) {
        HOOKS
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .retain(|(id, _)| *id != self.id);
    }
}

/// Register `hook` with each erasure entry point of this process (issue
/// #3047).
pub fn register_erasure_hook(hook: Arc<dyn ErasureHook>) -> ErasureHookHandle {
    let id = NEXT_HOOK.fetch_add(1, Ordering::Relaxed);
    HOOKS
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .push((id, hook));
    ErasureHookHandle { id }
}

/// Run each registered hook for `exec`. Returns the failure texts of all
/// of them.
///
/// # Errors
///
/// The first hook error.
pub(super) async fn run_hooks(
    conn: &mut AsyncPgConnection,
    exec: ExecutionId,
) -> HarvestResult<Vec<String>> {
    let hooks: Vec<Arc<dyn ErasureHook>> = HOOKS
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .iter()
        .map(|(_, hook)| Arc::clone(hook))
        .collect();
    let mut failures = Vec::new();
    for hook in hooks {
        failures.extend(hook.before_scrub(conn, exec).await?);
    }
    Ok(failures)
}
