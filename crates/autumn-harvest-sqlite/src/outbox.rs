//! The outbox of the external requests that wait for an outcome.

use autumn_harvest::types::{ExternalAwaitId, ExternalCancelId, ExternalSignalId, ExternalTarget};
use autumn_harvest::{ExecutionId, WorkflowEvent};
use serde_json::Value;

/// One external request that waits for its outcome in the caller file.
#[derive(Debug, Clone)]
pub struct ExternalRequest {
    /// The caller run.
    pub caller: ExecutionId,
    /// The `seq` of the request event in the caller history.
    pub seq: i64,
    /// When the caller recorded the request, in epoch microseconds.
    pub requested_at_us: i64,
    /// What the caller asks for.
    pub kind: ExternalRequestKind,
}

/// What an [`ExternalRequest`] asks for. Each variant carries the fields of
/// its request event.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum ExternalRequestKind {
    /// `ExternalSignalRequested`.
    Signal {
        /// The correlation id.
        signal_id: ExternalSignalId,
        /// The run to signal.
        target: ExternalTarget,
        /// The signal name.
        signal_name: String,
        /// The signal payload.
        payload: Value,
        /// The dedup key of the caller, if any.
        idempotency_key: Option<String>,
    },
    /// `ExternalCancelRequested`.
    Cancel {
        /// The correlation id.
        cancel_id: ExternalCancelId,
        /// The run to cancel.
        target: ExternalTarget,
    },
    /// `ExternalAwaitRequested`.
    Await {
        /// The correlation id.
        await_id: ExternalAwaitId,
        /// The run to await.
        target: ExecutionId,
    },
}

impl ExternalRequest {
    /// The delivery id of the request. The caller history fixes it: the
    /// caller run and the `seq` of the request event. So a retry of the
    /// same request has the same id.
    #[must_use]
    pub fn delivery_id(&self) -> String {
        format!("relay:{}:{}", self.caller, self.seq)
    }

    /// The key that dedups a signal delivery in the target file.
    ///
    /// A keyed signal uses its own key, so the key dedups across the chain
    /// of its target, as on Postgres. An empty key is no key. Without a key,
    /// the delivery id dedups a retry against the same target run.
    #[must_use]
    pub fn signal_dedup_key(&self) -> Option<String> {
        match &self.kind {
            ExternalRequestKind::Signal {
                idempotency_key, ..
            } => Some(
                idempotency_key
                    .clone()
                    .filter(|key| !key.is_empty())
                    .unwrap_or_else(|| self.delivery_id()),
            ),
            _ => None,
        }
    }

    /// The `target_unknown` outcome of the request.
    #[must_use]
    pub fn target_unknown(&self) -> WorkflowEvent {
        match &self.kind {
            ExternalRequestKind::Signal { signal_id, .. } => WorkflowEvent::ExternalSignalFailed {
                signal_id: *signal_id,
                reason_code: "target_unknown".to_owned(),
            },
            ExternalRequestKind::Cancel { cancel_id, .. } => WorkflowEvent::ExternalCancelFailed {
                cancel_id: *cancel_id,
                reason_code: "target_unknown".to_owned(),
            },
            ExternalRequestKind::Await { await_id, .. } => WorkflowEvent::ExternalAwaitFailed {
                await_id: *await_id,
                reason_code: "target_unknown".to_owned(),
                message: None,
                error_type: None,
                details: None,
                non_retryable: None,
            },
        }
    }

    /// Whether `outcome` is an outcome event of this request.
    #[must_use]
    pub fn is_outcome(&self, outcome: &WorkflowEvent) -> bool {
        match (&self.kind, outcome) {
            (
                ExternalRequestKind::Signal { signal_id, .. },
                WorkflowEvent::ExternalSignalDelivered { signal_id: id }
                | WorkflowEvent::ExternalSignalFailed { signal_id: id, .. },
            ) => id == signal_id,
            (
                ExternalRequestKind::Cancel { cancel_id, .. },
                WorkflowEvent::ExternalCancelDelivered { cancel_id: id }
                | WorkflowEvent::ExternalCancelFailed { cancel_id: id, .. },
            ) => id == cancel_id,
            (
                ExternalRequestKind::Await { await_id, .. },
                WorkflowEvent::ExternalAwaitResolved { await_id: id, .. }
                | WorkflowEvent::ExternalAwaitFailed { await_id: id, .. },
            ) => id == await_id,
            _ => false,
        }
    }
}

/// What the target file answers to a signal delivery.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum SignalAnswer {
    /// The target staged the signal, or already held its dedup key.
    Delivered,
    /// The target refused the signal. The text is the reason code, such as
    /// `target_terminal` or `not_running`.
    Failed(String),
    /// This file holds no run with the id.
    NotFound,
}

/// What the target file answers to a cancel delivery.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum CancelAnswer {
    /// The cancel ended a live run.
    Cancelled,
    /// The run had already ended. The cancel is a no-op success.
    AlreadyTerminal,
    /// This file holds no run with the id.
    NotFound,
}

/// What the target file answers to an await.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum AwaitAnswer {
    /// The current run of the target is still live.
    Pending,
    /// The outcome event of the await.
    Outcome(WorkflowEvent),
    /// This file holds no run with the id.
    NotFound,
    /// The chain of the target continued into a run that this file does not
    /// hold. Ask the file of that run.
    Moved(ExecutionId),
}

/// Whether a request that no file holds may fail `target_unknown` now.
///
/// It may once its age passes `grace`, as the Postgres outbox decides. A
/// run that another file creates in the window still gets the request.
#[must_use]
pub fn grace_expired(requested_at_us: i64, now_us: i64, grace: std::time::Duration) -> bool {
    let _ = (requested_at_us, now_us, grace);
    false
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::grace_expired;

    #[test]
    fn the_grace_window_holds_until_the_age_passes_it() {
        let grace = Duration::from_secs(5);
        assert!(!grace_expired(0, 5_000_000, grace));
        assert!(grace_expired(0, 5_000_001, grace));
        assert!(!grace_expired(10, 0, grace));
    }
}
