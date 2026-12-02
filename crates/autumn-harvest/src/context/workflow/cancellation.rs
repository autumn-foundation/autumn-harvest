//! Shared state and cancellation of a workflow run.

use crate::context::WorkflowContext;
use crate::context::state::PendingCancel;
use crate::error::{HarvestError, HarvestResult};
use std::any::{Any, TypeId};

impl WorkflowContext {
    /// Access typed shared state (e.g., email clients, config) injected via the builder.
    ///
    /// Because workflows must be deterministic and pure, they often need to access
    /// configuration, HTTP clients, or external service handles that were injected
    /// at application startup.
    ///
    /// Returns `None` if the state type was not registered.
    ///
    /// ## Examples
    ///
    /// ```rust
    /// use autumn_harvest::builder::HarvestBuilder;
    /// use autumn_harvest::context::WorkflowContext;
    ///
    /// struct AppConfig {
    ///     api_key: String,
    /// }
    ///
    /// // During application startup:
    /// let _harvest = HarvestBuilder::default()
    ///     .state(AppConfig { api_key: "secret-123".to_string() })
    ///     .build();
    ///
    /// // Inside a workflow function:
    /// # let ctx = WorkflowContext::for_replay_with_state(
    /// #    autumn_harvest::types::ExecutionId::new(),
    /// #    vec![],
    /// #    std::sync::Arc::new(std::collections::HashMap::from([(
    /// #        std::any::TypeId::of::<AppConfig>(),
    /// #        Box::new(AppConfig { api_key: "secret-123".to_string() }) as Box<dyn std::any::Any + Send + Sync>
    /// #    )]))
    /// # );
    /// if let Some(config) = ctx.state::<AppConfig>() {
    ///     assert_eq!(config.api_key, "secret-123");
    /// }
    /// ```
    #[must_use]
    pub fn state<T: Any + Send + Sync>(&self) -> Option<&T> {
        self.state.get(&TypeId::of::<T>())?.downcast_ref::<T>()
    }

    // ── Cancellation ──────────────────────────────────────────────────

    /// Returns `true` if a `WorkflowCancelled` event is in the history.
    /// It also returns `true` when the backend passes a pending cancel request
    /// (issue #2021).
    ///
    /// Workflows performing long-running loops or multi-step orchestration
    /// should check this periodically and bail out with cleanup when it
    /// returns `true`. Activity, timer and signal awaits already surface
    /// [`HarvestError::Cancelled`] when cancellation drops their result
    /// channels. This accessor is the analogous hook for code paths that
    /// never suspend.
    ///
    /// A pending request is hidden inside a non-cancellable block (issue
    /// #1984), so the block's cleanup does not stop on it.
    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        self.visible_cancellation_reason().is_some()
    }

    /// The cancellation reason that the workflow body sees (issue #1984).
    fn visible_cancellation_reason(&self) -> Option<&str> {
        if self.cancellation_pending == PendingCancel::BehindOpenBlock {
            return None;
        }
        if self.cancellation_pending == PendingCancel::Pending
            && self
                .scope_stack
                .lock()
                .expect("scope stack lock poisoned")
                .iter()
                .any(|frame| matches!(frame, crate::cancellation_scope::ScopeFrame::Shield))
        {
            return None;
        }
        self.cancellation_reason.as_deref()
    }

    /// Recorded cancellation reason when [`is_cancelled`](Self::is_cancelled)
    /// is true.
    ///
    /// If you implement a custom cancellation cleanup routine, you can use this
    /// to read the original message or reason that initiated the abort.
    #[must_use]
    pub fn cancellation_reason(&self) -> Option<&str> {
        self.visible_cancellation_reason()
    }

    /// Fail fast with [`HarvestError::Cancelled`] when the workflow has been
    /// cancelled.
    ///
    /// Intended for use at the top of long-running workflow sections so that
    /// cooperative cancellation can short-circuit the remaining work:
    ///
    /// A long-running loop does not yield to the runtime the way an activity
    /// await does. This check gives a fast path out of a compute-heavy or tight
    /// loop when cancellation is requested.
    ///
    /// ## Examples
    ///
    /// ```rust
    /// use autumn_harvest::context::WorkflowContext;
    /// use autumn_harvest::HarvestResult;
    ///
    /// # fn example(ctx: &WorkflowContext) -> HarvestResult<()> {
    /// for item in 0..1000 {
    ///     ctx.check_cancellation()?; // Returns Err if cancelled
    ///     // Process item...
    /// }
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// Returns [`HarvestError::Cancelled`] when
    /// [`is_cancelled`](Self::is_cancelled) is true.
    pub fn check_cancellation(&self) -> HarvestResult<()> {
        if let Some(reason) = self.visible_cancellation_reason() {
            return Err(HarvestError::Cancelled(reason.to_string()));
        }
        Ok(())
    }
}
