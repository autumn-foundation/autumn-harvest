//! The futures behind condition waits and timer races.

use super::WorkflowContext;
use super::command::WorkflowCommand;
use super::park::ParkToken;
use crate::error::{HarvestError, HarvestResult};
use serde_json::Value;
use tokio::sync::oneshot;

/// Future returned by [`WorkflowContext::await_condition`].
#[must_use = "futures do nothing unless you .await or poll them"]
pub struct AwaitConditionFut<F> {
    pub(super) predicate: F,
    /// Holds the park mark while the predicate is false (issue #1797).
    pub(super) park: ParkToken,
}

impl<F> std::future::Future for AwaitConditionFut<F>
where
    F: FnMut() -> bool + Unpin,
{
    type Output = HarvestResult<()>;

    fn poll(
        self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        let this = self.get_mut();
        if (this.predicate)() {
            this.park.release();
            std::task::Poll::Ready(Ok(()))
        } else {
            this.park.hold();
            std::task::Poll::Pending
        }
    }
}

/// Future returned by [`WorkflowContext::await_condition_timeout`].
#[must_use = "futures do nothing unless you .await or poll them"]
pub struct AwaitConditionTimeoutFut<'a, F> {
    pub(super) context: &'a WorkflowContext,
    pub(super) timer_id: String,
    pub(super) predicate: F,
    pub(super) timer_fut:
        std::pin::Pin<Box<dyn std::future::Future<Output = HarvestResult<()>> + Send + 'a>>,
}

impl<F> std::future::Future for AwaitConditionTimeoutFut<'_, F>
where
    F: FnMut() -> bool + Unpin,
{
    type Output = HarvestResult<bool>;

    fn poll(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        let this = self.get_mut();

        let cond_met = (this.predicate)();

        if cond_met {
            // Consuming any pending timer started event in history so replay matches correctly.
            if this.context.is_timer_started_next(&this.timer_id)
                && let std::task::Poll::Ready(Err(err)) = this.timer_fut.as_mut().poll(cx)
            {
                return std::task::Poll::Ready(Err(err));
            }
            // Unconditionally clean up any stale StartTimer command pushed to commands queue.
            if let Ok(mut cmds) = this.context.commands.lock() {
                cmds.retain(|buffered| {
                    if let WorkflowCommand::StartTimer { timer_id: id, .. } = &buffered.cmd {
                        id.as_str() != this.timer_id
                    } else {
                        true
                    }
                });
            }
            return std::task::Poll::Ready(Ok(true));
        }

        match this.timer_fut.as_mut().poll(cx) {
            std::task::Poll::Ready(Ok(())) => std::task::Poll::Ready(Ok(false)),
            std::task::Poll::Ready(Err(err)) => std::task::Poll::Ready(Err(err)),
            std::task::Poll::Pending => std::task::Poll::Pending,
        }
    }
}

/// Live-mode future for the signal-vs-deadline race (issue #476).
///
/// Polls the signal channel before the timer channel so that an in-cycle
/// resolution of both always picks the signal deterministically. A dropped
/// channel means "will never resolve", not an error. So a harness that
/// resolves only one side and drops the other sender still completes the
/// race. Only when **both** senders are gone does the future resolve to
/// [`HarvestError::Cancelled`].
pub(super) struct SignalOrTimerRaceFut {
    pub(super) signal_name: String,
    pub(super) signal_rx: oneshot::Receiver<Value>,
    pub(super) timer_rx: oneshot::Receiver<()>,
    pub(super) signal_gone: bool,
    pub(super) timer_gone: bool,
}

impl std::future::Future for SignalOrTimerRaceFut {
    type Output = HarvestResult<Option<Value>>;

    fn poll(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        let this = self.get_mut();

        if !this.signal_gone {
            match std::pin::Pin::new(&mut this.signal_rx).poll(cx) {
                std::task::Poll::Ready(Ok(payload)) => {
                    return std::task::Poll::Ready(Ok(Some(payload)));
                }
                std::task::Poll::Ready(Err(_)) => this.signal_gone = true,
                std::task::Poll::Pending => {}
            }
        }

        if !this.timer_gone {
            match std::pin::Pin::new(&mut this.timer_rx).poll(cx) {
                std::task::Poll::Ready(Ok(())) => return std::task::Poll::Ready(Ok(None)),
                std::task::Poll::Ready(Err(_)) => this.timer_gone = true,
                std::task::Poll::Pending => {}
            }
        }

        if this.signal_gone && this.timer_gone {
            return std::task::Poll::Ready(Err(HarvestError::Cancelled(format!(
                "signal-or-timeout race '{}' cancelled: result channels dropped",
                this.signal_name
            ))));
        }

        std::task::Poll::Pending
    }
}

/// Poll-both future for the child-workflow-vs-deadline race (issue #779).
///
/// Mirrors [`SignalOrTimerRaceFut`]: resolves to `Ok(Some(output))` when the
/// child result arrives first and `Ok(None)` when the deadline timer fires
/// first. The child branch is polled first. So if both channels resolve in the
/// same wake, the child's output wins. That matches the recorded-history-order
/// contract, where an already-resolved child terminal precedes its stray timer
/// fire.
pub(super) struct ChildOrTimerRaceFut {
    pub(super) workflow_name: String,
    pub(super) child_rx: oneshot::Receiver<Result<Value, String>>,
    pub(super) timer_rx: oneshot::Receiver<()>,
    pub(super) child_gone: bool,
    pub(super) timer_gone: bool,
}

impl std::future::Future for ChildOrTimerRaceFut {
    type Output = HarvestResult<Option<Value>>;

    fn poll(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        let this = self.get_mut();

        if !this.child_gone {
            match std::pin::Pin::new(&mut this.child_rx).poll(cx) {
                std::task::Poll::Ready(Ok(Ok(output))) => {
                    return std::task::Poll::Ready(Ok(Some(output)));
                }
                // Live child failure: decode the typed envelope so the parent
                // observes a typed `HarvestError::WorkflowFailed` (issue #767),
                // consistent with the replay path.
                std::task::Poll::Ready(Ok(Err(error))) => {
                    return std::task::Poll::Ready(Err(HarvestError::workflow_failed(
                        format!("child-workflow:{}", this.workflow_name),
                        &error,
                    )));
                }
                std::task::Poll::Ready(Err(_)) => this.child_gone = true,
                std::task::Poll::Pending => {}
            }
        }

        if !this.timer_gone {
            match std::pin::Pin::new(&mut this.timer_rx).poll(cx) {
                std::task::Poll::Ready(Ok(())) => return std::task::Poll::Ready(Ok(None)),
                std::task::Poll::Ready(Err(_)) => this.timer_gone = true,
                std::task::Poll::Pending => {}
            }
        }

        if this.child_gone && this.timer_gone {
            return std::task::Poll::Ready(Err(HarvestError::Cancelled(format!(
                "child-or-timeout race '{}' cancelled: result channels dropped",
                this.workflow_name
            ))));
        }

        std::task::Poll::Pending
    }
}
