//! The types that race several workflow branches.

use super::WorkflowContext;
use crate::error::{HarvestError, HarvestResult};
use crate::types::{ActivityExecId, ExecutionId, TimerId};
use serde_json::Value;
use tokio::sync::oneshot;

// ---------------------------------------------------------------------------
// ctx.race() — deterministic race/select primitive (issue #600)
// ---------------------------------------------------------------------------

/// One branch of a [`RaceBuilder`] (issue #600).
pub(super) enum RaceBranchKind {
    Activity {
        name: String,
        input: Value,
        queue: String,
        retry: Option<crate::policy::RetryPolicy>,
        start_to_close: Option<std::time::Duration>,
    },
    ChildWorkflow {
        workflow_name: String,
        input: Value,
    },
    /// A durable deadline branch. Composes freely with every other branch kind
    /// (issue #950); the exactly-one-timer + exactly-one-signal pair keeps its
    /// dedicated legacy path — see [`RaceBuilder::run`].
    Timer {
        duration_secs: u64,
    },
    /// A signal-arrival branch. Composes freely with every other branch kind
    /// (issue #950); the exactly-one-timer + exactly-one-signal pair keeps its
    /// dedicated legacy path — see [`RaceBuilder::run`].
    Signal {
        signal_name: String,
    },
}

pub(super) struct RaceBranch {
    pub(super) kind: RaceBranchKind,
    pub(super) label: Option<String>,
}

/// A still-open race branch that the history check of
/// `WorkflowContext::race_impl` finds. It carries the durable resource id it
/// needs if it loses the race and must be cancelled.
pub(super) struct RaceDispatch {
    /// Index into the original branch list.
    pub(super) index: usize,
    pub(super) activity_id: Option<ActivityExecId>,
    pub(super) child_id: Option<ExecutionId>,
    /// The reserved `__race:{seq}:{index}` id of a timer branch's durable timer
    /// (issue #950). `Some` only for [`RaceBranchKind::Timer`] branches; a
    /// losing timer's still-armed row is deleted via `CancelRaceLosers.timers`.
    pub(super) timer_id: Option<TimerId>,
    /// `true` when this branch was never dispatched, so its command must carry
    /// full scheduling parameters. `false` when it is already in history and
    /// needs only a `WaitForActivity` re-park.
    pub(super) is_new: bool,
}

/// The winning branch of a resolved [`WorkflowContext::race`] (issue #600).
#[derive(Debug, Clone)]
pub struct RaceWinner {
    /// Index of the winning branch, in the order branches were added to the
    /// [`RaceBuilder`].
    ///
    /// The legacy exactly-one-timer + exactly-one-signal shape is the
    /// **exception**. There the index is fixed by role (timer = `0`, signal =
    /// `1`), whatever the `.timer()`/`.signal()` call order. See
    /// [`RaceBuilder`]'s docs.
    pub index: usize,
    /// The label attached via [`RaceBuilder::label`], if any.
    pub label: Option<String>,
    /// The winning branch's value: the activity/child-workflow output, the
    /// signal payload, or `Value::Null` for a timer branch.
    pub value: Value,
}

impl RaceWinner {
    /// Deserialize the winning branch's value into `O`.
    ///
    /// # Errors
    ///
    /// Returns [`HarvestError::Serialization`] if `O` cannot be deserialized
    /// from the winning branch's JSON value.
    pub fn decode<O: serde::de::DeserializeOwned>(&self) -> HarvestResult<O> {
        serde_json::from_value(self.value.clone()).map_err(HarvestError::Serialization)
    }
}

/// Builder for [`WorkflowContext::race`] (issue #600): await the first of
/// several concurrent ctx-managed awaitables and durably cancel the losers.
///
/// # Supported shapes
///
/// - **N activity branches** (`N >= 1`, via [`Self::activity`]/[`Self::activity_raw`]):
///   races activities. Every losing activity is durably cancelled. Its task
///   row leaves `PENDING`/`RUNNING`, and a synthetic
///   `ActivityFailed { error: "lost race to a sibling branch" }` terminal is
///   recorded with the existing event variant. So replay always resolves that
///   branch to a terminal instead of looping on `ActivityInProgress`.
/// - **N child-workflow branches** (`N >= 1`, via [`Self::child_workflow`]):
///   races child workflows. Every losing child is durably cancelled through
///   `cancel_workflow_execution_collect`, as external cancel does (issue #492).
/// - **Any mix of the four kinds** (issue #950): activities, child workflows,
///   [`Self::timer`] deadlines and [`Self::signal`] waits compose freely in one
///   call. Examples: hedge a slow activity against a deadline, await a child
///   under a timeout, or listen for an abort signal while an activity runs.
///   The worker persists the whole mixed batch in **one transaction**. Each
///   branch resolves on its own when its event arrives. A timer branch arms a
///   durable timer under the reserved, deterministic id `__race:{seq}:{index}`.
///   When it loses, the `CancelRaceLosers` teardown deletes that still-armed
///   row, as it cancels a losing activity or child. A losing signal branch
///   needs no teardown: an undelivered signal stays visible to a later wait. A
///   timer branch's [`RaceWinner::value`] is [`Value::Null`].
/// - **Exactly one [`Self::timer`] + exactly one [`Self::signal`]**: kept as a
///   thin wrapper around the fully-tested
///   [`WorkflowContext::receive_signal_timeout`]/`wait_for_signal_timeout`
///   primitive (issue #476). So histories recorded before #950 replay
///   unchanged. This shape records the reserved
///   `__signal_timeout:{seq}:{name}` timer id and **no** `race:{seq}` open
///   marker. [`RaceWinner::index`] is a **fixed, role-based** value: the timer
///   branch is always `0` and the signal branch is always `1`. It is not the
///   branch position in the builder chain. Recorded history order alone picks
///   the winner, whatever the call order. So reordering `.timer()`/`.signal()`
///   between deploys never flips the index an in-flight execution sees.
///
/// The only awaitable that cannot join a race is an inline **local activity**.
/// It resolves within the decision cycle and does not park. So it is rejected
/// with a typed error, and it does not silently defer its siblings (issue
/// #950). Arbitrary non-ctx user futures stay outside the determinism contract
/// (guardrail HVG010).
///
/// # Determinism contract
///
/// The existing `MarkerRecorded` event records the winning branch, like the
/// marker of `execute_activity_fan_out`, with no new `WorkflowEvent` variant.
/// An "open" marker (`race:{seq}`) fixes the branch count on first dispatch.
/// A "winner" marker (`race_winner:{seq}`) fixes the winning index once
/// decided. Every later replay of the same history *verifies* the recorded
/// winner and does not derive it again. So a code change that flips the
/// outcome fails as [`HarvestError::NonDeterministic`] and does not silently
/// diverge.
///
/// Several branches can already have a terminal result in history when the
/// race is (re-)evaluated. For example, two activities both finished before
/// the workflow task noticed. The **lowest-indexed** resolved branch then
/// wins. This tie-break is documented and deterministic. It mirrors the
/// signal-first tie-break of `receive_signal_timeout` for its own in-cycle
/// case.
///
/// # Example
///
/// Racing two activities and durably cancelling the loser, in five lines:
///
/// ```rust,ignore
/// let winner = ctx.race()
///     .activity(&fetch_primary_info(), input.clone())
///     .activity(&fetch_fallback_info(), input)
///     .run().await?;
/// let quote: Quote = winner.decode()?;
/// ```
pub struct RaceBuilder<'a> {
    pub(super) ctx: &'a WorkflowContext,
    pub(super) branches: Vec<RaceBranch>,
    /// First serialization failure encountered while building branches
    /// (`.activity`/`.child_workflow`), surfaced by [`Self::run`] instead of
    /// silently degrading the branch's input to `Value::Null`.
    pub(super) pending_error: Option<HarvestError>,
}

impl RaceBuilder<'_> {
    fn fail(mut self, err: HarvestError) -> Self {
        if self.pending_error.is_none() {
            self.pending_error = Some(err);
        }
        self
    }

    /// Add a typed activity branch, using `info`'s registered queue/retry/timeout defaults.
    #[must_use]
    pub fn activity<I: serde::Serialize>(self, info: &crate::info::ActivityInfo, input: I) -> Self {
        match serde_json::to_value(input) {
            Ok(json_input) => {
                let queue = info.default_queue.unwrap_or("default").to_string();
                let (retry, start_to_close) = self.ctx.activity_call_defaults(info);
                self.push(RaceBranchKind::Activity {
                    name: info.name.to_string(),
                    input: json_input,
                    queue,
                    retry,
                    start_to_close,
                })
            }
            Err(err) => self.fail(err.into()),
        }
    }

    /// Add an untyped activity branch by name.
    #[must_use]
    pub fn activity_raw(self, name: &str, input: Value, queue: &str) -> Self {
        self.push(RaceBranchKind::Activity {
            name: name.to_string(),
            input,
            queue: queue.to_string(),
            retry: None,
            start_to_close: None,
        })
    }

    /// Add a child-workflow branch.
    #[must_use]
    pub fn child_workflow<I: serde::Serialize>(
        self,
        info: &crate::info::WorkflowInfo,
        input: I,
    ) -> Self {
        match serde_json::to_value(input) {
            Ok(json_input) => self.child_workflow_raw(info.name, json_input),
            Err(err) => self.fail(err.into()),
        }
    }

    /// Add an untyped child-workflow branch by name.
    #[must_use]
    pub fn child_workflow_raw(self, workflow_name: &str, input: Value) -> Self {
        self.push(RaceBranchKind::ChildWorkflow {
            workflow_name: workflow_name.to_string(),
            input,
        })
    }

    /// Add a durable-timer branch — the deadline arm of a hedged or
    /// timeout-bounded race. Composes with any other branch kind (issue #950).
    /// `timeout` is rounded **up** to whole seconds. A timer win resolves to
    /// [`RaceWinner::value`] `Value::Null`.
    #[must_use]
    pub fn timer(self, timeout: std::time::Duration) -> Self {
        let duration_secs = timeout
            .as_secs()
            .saturating_add(u64::from(timeout.subsec_nanos() > 0));
        self.push(RaceBranchKind::Timer { duration_secs })
    }

    /// Add a signal branch — e.g. an abort signal interrupting a running
    /// activity or child workflow. Composes with any other branch kind (issue
    /// #950). A signal win resolves to the signal's payload.
    #[must_use]
    pub fn signal(self, signal_name: &str) -> Self {
        self.push(RaceBranchKind::Signal {
            signal_name: signal_name.to_string(),
        })
    }

    /// Label the most recently added branch (surfaced on [`RaceWinner::label`]).
    #[must_use]
    pub fn label(mut self, label: &str) -> Self {
        if let Some(last) = self.branches.last_mut() {
            last.label = Some(label.to_string());
        }
        self
    }

    fn push(mut self, kind: RaceBranchKind) -> Self {
        self.branches.push(RaceBranch { kind, label: None });
        self
    }

    /// Resolve the race: await the first branch to complete and durably
    /// cancel the losers.
    ///
    /// # Errors
    ///
    /// - [`HarvestError::Serialization`] if a typed [`Self::activity`] or
    ///   [`Self::child_workflow`] branch's input could not be serialized
    ///   (surfaced here rather than silently running the branch with a
    ///   `null` input).
    /// - [`HarvestError::Config`] if zero branches were added.
    /// - [`HarvestError::Cancelled`] if the workflow has been cancelled.
    /// - [`HarvestError::NonDeterministic`] if replay disagrees with a
    ///   previously recorded winner or branch count.
    /// - Whatever error the winning branch itself failed with.
    pub async fn run(self) -> HarvestResult<RaceWinner> {
        if let Some(err) = self.pending_error {
            return Err(err);
        }
        self.ctx.race_impl(self.branches).await
    }
}

/// Counts one `ctx.race()` call in flight while it lives (issue #2007).
///
/// The race future holds it across its awaits. Dropping the future, or the
/// end of the race, drops it.
pub(super) struct OpenRace<'a>(&'a std::sync::atomic::AtomicUsize);

impl<'a> OpenRace<'a> {
    pub(super) fn enter(count: &'a std::sync::atomic::AtomicUsize) -> Self {
        count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Self(count)
    }
}

impl Drop for OpenRace<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
    }
}

/// The live-mode receiving end of one race branch (issue #950).
///
/// The four branch kinds park on channels of three payload types. Activities
/// and child workflows use `Result<Value, String>`. A signal uses `Value`, and
/// a timer uses `()`. So a mixed race cannot hold a homogeneous
/// `Vec<oneshot::Receiver<_>>`. Each variant normalises to the same
/// `Result<Value, String>` the race future yields.
pub(super) enum RaceBranchReceiver {
    /// An activity or child-workflow branch: the worker sends the branch's
    /// output or its error string.
    Output(oneshot::Receiver<Result<Value, String>>),
    /// A signal branch: the worker sends the signal payload.
    Signal(oneshot::Receiver<Value>),
    /// A timer branch: the fire carries no value, so it normalises to
    /// [`Value::Null`] — the same value [`RaceWinner::value`] documents for a
    /// timer win.
    Timer(oneshot::Receiver<()>),
}

impl RaceBranchReceiver {
    /// Poll this branch, normalising its payload. `Ready(Err(_))` means the
    /// sender was dropped (the branch will never resolve live).
    fn poll_normalized(
        &mut self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<Result<Value, String>, oneshot::error::RecvError>> {
        match self {
            Self::Output(rx) => std::pin::Pin::new(rx).poll(cx),
            Self::Signal(rx) => std::pin::Pin::new(rx).poll(cx).map(|r| r.map(Ok)),
            Self::Timer(rx) => std::pin::Pin::new(rx)
                .poll(cx)
                .map(|r| r.map(|()| Ok(Value::Null))),
        }
    }
}

/// Live-mode future for `ctx.race()` (issue #600).
///
/// Each poll checks every still-pending branch receiver in ascending index
/// order. So a live in-cycle tie, with several receivers ready in one poll,
/// always resolves to the lowest-indexed branch. That is the deterministic
/// tie-break `settle_race` documents for the history-derived case. A dropped
/// channel is removed and treated as "will never resolve". The future
/// resolves to [`HarvestError::Cancelled`] only when every receiver is gone.
pub(super) struct RaceFirstFut {
    pub(super) receivers: Vec<(usize, RaceBranchReceiver)>,
}

impl std::future::Future for RaceFirstFut {
    type Output = HarvestResult<(usize, Result<Value, String>)>;

    fn poll(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        let this = self.get_mut();
        let mut i = 0;
        while i < this.receivers.len() {
            match this.receivers[i].1.poll_normalized(cx) {
                std::task::Poll::Ready(Ok(result)) => {
                    let (index, _) = this.receivers.remove(i);
                    return std::task::Poll::Ready(Ok((index, result)));
                }
                std::task::Poll::Ready(Err(_)) => {
                    this.receivers.remove(i);
                }
                std::task::Poll::Pending => {
                    i += 1;
                }
            }
        }
        if this.receivers.is_empty() {
            std::task::Poll::Ready(Err(HarvestError::Cancelled(
                "race: all branch channels dropped".to_string(),
            )))
        } else {
            std::task::Poll::Pending
        }
    }
}
