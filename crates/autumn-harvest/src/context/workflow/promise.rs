//! Durable promises.

use crate::context::WorkflowContext;
use crate::error::{HarvestError, HarvestResult};

impl WorkflowContext {
    // ── Durable promises (issue #1985) ─────────────────────────────────────

    /// A durable promise with the key `key` in this run.
    ///
    /// The key is part of the token, so a caller that knows the run can build
    /// the token. Use [`new_promise`](Self::new_promise) for a key that
    /// nobody can guess. A key settles once per run. See
    /// [`crate::durable_promise`].
    ///
    /// Each call records the token in one `SideEffectRecorded` event. Replay
    /// reads the token from history, so it does not depend on the execution
    /// id of the replaying run.
    ///
    /// # Errors
    ///
    /// Returns [`HarvestError::Config`] if `key` is empty, longer than
    /// [`crate::durable_promise::MAX_PROMISE_KEY_LEN`] bytes, or holds a
    /// character outside `[A-Za-z0-9._:-]`. Also returns it if this run
    /// already has a handle for `key`. A key settles once, so a second
    /// handle would wait forever. Keep the first handle and wait on it again.
    /// Returns the errors of [`side_effect`](Self::side_effect).
    ///
    /// # Panics
    ///
    /// Panics if the internal matcher or commands mutex is poisoned.
    pub fn promise(
        &self,
        key: impl Into<String>,
    ) -> HarvestResult<crate::durable_promise::DurablePromise<'_>> {
        let fresh = crate::durable_promise::PromiseId::new(self.execution_id(), key)
            .map_err(|e| HarvestError::Config(e.to_string()))?;
        // Refuse before the token is recorded, so the refusal leaves no event.
        let first_handle = self
            .promise_keys
            .lock()
            .expect("promise key set poisoned")
            .insert(fresh.key().to_owned());
        if !first_handle {
            return Err(HarvestError::Config(format!(
                "promise key '{}' already has a handle in this run; wait on that handle",
                fresh.key()
            )));
        }
        let promise = self.record_promise(|| fresh)?;
        // A reset fork replays the source run's token. Its key can differ from
        // `key` when the key names the run. Register the recorded key too, so
        // a second handle for it is refused in the fork as in the source run.
        self.promise_keys
            .lock()
            .expect("promise key set poisoned")
            .insert(promise.id().key().to_owned());
        Ok(promise)
    }

    /// A durable promise with a new `UUIDv7` key.
    ///
    /// This is the Restate awakeable shape. Send `promise.id().to_string()`
    /// to the caller that settles it. The token is recorded as for
    /// [`promise`](Self::promise).
    ///
    /// # Errors
    ///
    /// Returns the errors of [`side_effect`](Self::side_effect).
    ///
    /// # Panics
    ///
    /// Panics if the internal matcher or commands mutex is poisoned.
    pub fn new_promise(&self) -> HarvestResult<crate::durable_promise::DurablePromise<'_>> {
        let execution_id = self.execution_id();
        let promise = self.record_promise(|| {
            crate::durable_promise::PromiseId::from_uuid(execution_id, uuid::Uuid::now_v7())
        })?;
        // Register the recorded key, so `promise` refuses a second handle for
        // it. Replay records the same key, so the set is the same.
        self.promise_keys
            .lock()
            .expect("promise key set poisoned")
            .insert(promise.id().key().to_owned());
        Ok(promise)
    }

    /// Records a promise token once and returns the recorded token on replay.
    ///
    /// A reset fork replays the carried history under a new execution id.
    /// The recorded token keeps its activity inputs byte-identical.
    fn record_promise<F>(
        &self,
        mint: F,
    ) -> HarvestResult<crate::durable_promise::DurablePromise<'_>>
    where
        F: FnOnce() -> crate::durable_promise::PromiseId,
    {
        let id = self.side_effect(crate::durable_promise::PROMISE_SIDE_EFFECT_NAME, mint)?;
        Ok(crate::durable_promise::DurablePromise::new(self, id))
    }

    /// Resolves a durable promise that another run created.
    ///
    /// The settlement is a signal to that run with the promise idempotency
    /// key, so only the first settlement wins. See
    /// [`signal_external_workflow_with_idempotency`](Self::signal_external_workflow_with_idempotency).
    ///
    /// # Errors
    ///
    /// Returns [`HarvestError::Serialization`] if `value` cannot be
    /// serialized. Same as
    /// [`signal_external_workflow`](Self::signal_external_workflow) otherwise.
    ///
    /// # Panics
    ///
    /// Panics if the internal matcher or commands mutex is poisoned.
    pub async fn resolve_promise<P: serde::Serialize>(
        &self,
        id: &crate::durable_promise::PromiseId,
        value: P,
    ) -> HarvestResult<()> {
        let settlement =
            crate::durable_promise::PromiseSettlement::resolved(serde_json::to_value(value)?);
        self.settle_promise(id, &settlement).await
    }

    /// Rejects a durable promise that another run created.
    ///
    /// # Errors
    ///
    /// Same as [`resolve_promise`](Self::resolve_promise).
    ///
    /// # Panics
    ///
    /// Panics if the internal matcher or commands mutex is poisoned.
    pub async fn reject_promise(
        &self,
        id: &crate::durable_promise::PromiseId,
        error: impl Into<String>,
    ) -> HarvestResult<()> {
        let settlement = crate::durable_promise::PromiseSettlement::rejected(error);
        self.settle_promise(id, &settlement).await
    }

    async fn settle_promise(
        &self,
        id: &crate::durable_promise::PromiseId,
        settlement: &crate::durable_promise::PromiseSettlement,
    ) -> HarvestResult<()> {
        self.signal_external_workflow_with_idempotency(
            id.execution_id(),
            &id.signal_name(),
            settlement.to_value(),
            id.idempotency_key(),
        )
        .await
    }
}
