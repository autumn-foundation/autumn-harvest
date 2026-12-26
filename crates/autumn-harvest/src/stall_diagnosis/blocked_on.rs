//! The discriminated root-cause verdict and the blocking circuit phases.

use super::health::ExecutionHealth;
use jiff::Timestamp;
use serde::{Deserialize, Serialize};

/// The single, discriminated root cause a run is blocked on.
///
/// Serialized internally tagged (`{"type": "activity_no_worker", "queue": ...}`)
/// so a caller switches on one stable, `snake_case` discriminator.
///
/// Every variant is a *closed* case. A new one is an additive wire change.
/// Callers treat an unrecognized `type` as "some newer cause", not an error.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum BlockedOn {
    /// Work is in flight.
    ///
    /// An activity is claimed/running on a worker, or it is due, unimpeded,
    /// and waiting for a free dispatch slot.
    HealthyInProgress,
    /// Parked on a signal that has not arrived.
    AwaitingSignal {
        /// The awaited signal's name.
        signal_name: String,
        /// When the wait began, where recorded history can date it.
        #[serde(skip_serializing_if = "Option::is_none")]
        since: Option<Timestamp>,
    },
    /// Sleeping on a durable timer that has not fired yet.
    SleepingTimer {
        /// When the timer is due to fire.
        fires_at: Timestamp,
    },
    /// Waiting on a child workflow that has not reached a terminal state.
    PendingChild {
        /// The child's execution id.
        child_exec_id: String,
        /// The child's current state.
        child_state: String,
    },
    /// An activity is in retry backoff: it failed and is scheduled to run again.
    ActivityRetrying {
        /// The activity being retried, where the task row names one.
        #[serde(skip_serializing_if = "Option::is_none")]
        activity_name: Option<String>,
        /// The attempt number recorded on the task row.
        attempt: i32,
        /// The most recent failure recorded on the task row, if any.
        #[serde(skip_serializing_if = "Option::is_none")]
        last_error: Option<String>,
        /// When the next attempt becomes claimable (the task's `scheduled_at`).
        #[serde(skip_serializing_if = "Option::is_none")]
        next_attempt_at: Option<Timestamp>,
    },
    /// The dispatcher pushed an activity into the future with no failure
    /// recorded against it.
    ///
    /// Causes are a dispatch-time rate-limit deferral (issue #699 / #369), a
    /// session-capacity deferral (#606), or a capability-miss redelivery
    /// (#804). [`Self::ActivityRetrying`] differs: it requires evidence that
    /// an attempt failed.
    ActivityDeferred {
        /// The deferred activity, where the task row names one.
        #[serde(skip_serializing_if = "Option::is_none")]
        activity_name: Option<String>,
        /// When the task becomes claimable again (the task's `scheduled_at`).
        next_attempt_at: Timestamp,
    },
    /// **No live worker is polling this activity's task queue.** The condition
    /// issue #486's coarse `pending_activity` bucket cannot express, and the one
    /// that never self-heals.
    ActivityNoWorker {
        /// The task queue with no live poller.
        queue: String,
        /// The activity waiting on it, where the task row names one.
        #[serde(skip_serializing_if = "Option::is_none")]
        activity_name: Option<String>,
    },
    /// The activity's per-activity circuit breaker is open (or half-open), so
    /// dispatch short-circuits until it recovers. It defers by default, or
    /// fails in fail-fast mode (issue #1809).
    ActivityCircuitOpen {
        /// The activity whose breaker is tripped.
        activity_name: String,
        /// The observed phase. Load-bearing for triage: a `half_open` breaker
        /// is already recovering, because a probe is admitted or in flight. It
        /// closes on success with no operator action. An operator-forced
        /// `open` breaker needs a manual `force-close`.
        phase: BlockingCircuitPhase,
        /// **Authoritative**: `true` when an operator explicitly forced this
        /// breaker open (`CircuitBreakerRegistry::force_open`), sourced directly
        /// from `CircuitSnapshot::forced_open` — never inferred from whether
        /// `cooldown_until` could be computed. Always `false` when `phase` is
        /// `half_open` (a forced-open breaker's phase never leaves `Open` until
        /// an explicit `force_close`, so the two never coexist).
        ///
        /// Issue #1193: `cooldown_until` alone is NOT a safe
        /// discriminator. `CircuitBreakerPolicy::new` accepts any
        /// `std::time::Duration` for its cooldown. An organically-tripped
        /// breaker with a cooldown outside jiff's range also reports
        /// `cooldown_until: None` (see `circuit_cooldown_until` in `diagnose_core.rs`).
        /// By that field alone, it looks like a forced-open breaker. This
        /// field is the fix. It comes from the registry's own flag, so it is
        /// correct even when the display deadline cannot be constructed.
        forced_open: bool,
        /// When a half-open probe becomes admissible.
        ///
        /// `None` in three cases. A `half_open` breaker admits a probe *now*.
        /// An operator-forced open admits no probe on any timer. An organic
        /// trip can have a cooldown that `DateTime` cannot represent. This
        /// field is informational only. Read `forced_open` for the authoritative
        /// origin, not the presence of this field.
        #[serde(skip_serializing_if = "Option::is_none")]
        cooldown_until: Option<Timestamp>,
    },
    /// The activity's rate-limit bucket is exhausted.
    ActivityRateLimited {
        /// The exhausted bucket key.
        key: String,
        /// The activity waiting on it.
        #[serde(skip_serializing_if = "Option::is_none")]
        activity_name: Option<String>,
    },
    /// **The activity's rate-limit bucket row does not exist.**
    ///
    /// This differs from [`Self::ActivityRateLimited`]. The gate of
    /// `claim_task` is `EXISTS(bucket WHERE ... >= 1.0)`, so it refuses a key
    /// with no row *forever*. Nothing refills a row that does not exist.
    /// Folding it into saturation would give this permanent condition a
    /// `healthy` verdict whose summary promises automatic refill.
    ///
    /// Reachable when the bucket's auto-registration failed, the row was
    /// deleted, or startup skipped it as an invalid config. Fix the bucket
    /// (or remove the activity's rate limit) — no amount of waiting clears it.
    ActivityRateLimitBucketMissing {
        /// The bucket key with no row.
        key: String,
        /// The activity waiting on it.
        #[serde(skip_serializing_if = "Option::is_none")]
        activity_name: Option<String>,
    },
    /// The activity's per-key concurrency cap is saturated.
    ActivityConcurrencyDeferred {
        /// The saturated concurrency key.
        key: String,
        /// The activity waiting on it.
        #[serde(skip_serializing_if = "Option::is_none")]
        activity_name: Option<String>,
    },
    /// An operator has paused the activity's task queue (issue #619), so no
    /// worker will claim it until the pause is lifted.
    ActivityQueuePaused {
        /// The held queue.
        queue: String,
        /// The activity waiting on it.
        #[serde(skip_serializing_if = "Option::is_none")]
        activity_name: Option<String>,
    },
    /// An operator has paused this **activity type** (issue #807).
    ///
    /// The `paused_activities` anti-join of `claim_task` rejects the row on
    /// every queue on the shard until the pause is lifted.
    ///
    /// Distinct from [`Self::ActivityQueuePaused`]: that holds a whole queue,
    /// this holds one activity type wherever it runs. A row can be held by
    /// both, and the lever an operator must pull differs.
    ActivityPaused {
        /// The held activity type. Never optional: a pause is keyed by name, so
        /// a row with no activity name cannot be held by one.
        activity_name: String,
    },
    /// **A durable timer's deadline has passed but nothing fired it.**
    ///
    /// Timers fire only when a worker claims the owning workflow task
    /// (`worker::ingest_due_timers_and_signals`). No independent timer scanner
    /// exists. So an unfired past-due timer means that task was never claimed.
    /// [`BlockedOn::NoPendingWork`] reports the same lost-task stall for a run
    /// with no rows. This variant names it, so a timer alone does not make it
    /// a healthy sleep.
    TimerOverdue {
        /// The deadline that has already elapsed.
        fires_at: Timestamp,
        /// How far past the deadline the run is, in whole seconds.
        overdue_by_seconds: i64,
    },
    /// Waiting on an external system to complete a handed-off activity.
    AwaitingExternalHandoff {
        /// The completion token issued to the external system.
        token: String,
        /// The handed-off activity's name.
        #[serde(skip_serializing_if = "Option::is_none")]
        activity_name: Option<String>,
    },
    /// An operator paused this specific execution (issue #383).
    Paused {
        /// Who requested the pause, where recorded.
        #[serde(skip_serializing_if = "Option::is_none")]
        actor: Option<String>,
        /// When the pause took effect.
        #[serde(skip_serializing_if = "Option::is_none")]
        since: Option<Timestamp>,
    },
    /// Replay detected non-determinism and the engine blocked the run
    /// (issue #603) rather than failing it terminally.
    ///
    /// The execution stays `RUNNING`. Its workflow task is re-pended at a
    /// capped-exponential backoff, **indefinitely**. That stops only when a
    /// build that replays the recorded history cleanly is deployed. By row
    /// shape alone it looks like an ordinary dispatcher deferral. This verdict
    /// names it: roll back (or forward-fix) the workflow code.
    NonDeterminismBlocked {
        /// When the engine first blocked this run.
        since: Timestamp,
        /// The recorded divergence, where one was stamped.
        #[serde(skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
        /// How many times the block has re-fired — a rough age of the wedge.
        block_count: i32,
    },
    /// Replay found the run parked on a durable wait with no side-table row.
    ///
    /// No side table that this endpoint reads holds such a wait. Examples are
    /// a `ctx.await_condition` park, a durable mutex acquire (issue #691), an
    /// admitted update awaiting its handler result, or a parked
    /// external-workflow operation (#492/#757/#751).
    ///
    /// The replay-derived wait set (issue #615) names it, not the database.
    /// It is reported only when no side table produced a more precise cause.
    /// So it replaces a false [`Self::NoPendingWork`] and never masks a
    /// specific verdict.
    AwaitingReplayWait {
        /// The awaitable kind replay reported (`condition`, `mutex`, `update`,
        /// `external_workflow`, `activity`, `child_workflow`, `timer`).
        wait_kind: String,
        /// The awaitable's label, where replay names one. `None` for an
        /// `await_condition` park (the API takes no site label).
        #[serde(skip_serializing_if = "Option::is_none")]
        name: Option<String>,
        /// When the wait began, where recorded history can date it.
        #[serde(skip_serializing_if = "Option::is_none")]
        since: Option<Timestamp>,
    },
    /// **No live worker is polling the queue the run's own workflow task sits
    /// on.** The workflow-task analogue of [`Self::ActivityNoWorker`]: the
    /// decision cycle itself can never be claimed, so the run cannot advance
    /// even though nothing is individually wedged.
    WorkflowNoWorker {
        /// The workflow task queue with no live poller.
        queue: String,
    },
    /// An operator has paused the queue of the run's own workflow task.
    ///
    /// No worker claims the decision cycle until the pause is lifted (issue
    /// #619).
    WorkflowQueuePaused {
        /// The held workflow task queue.
        queue: String,
    },
    /// A non-terminal execution with no pending work of any kind — the
    /// executor-loss / lost-task indicator.
    NoPendingWork,
}

impl BlockedOn {
    /// Stable, low-cardinality discriminator matching the serialized `type`.
    #[must_use]
    pub const fn kind(&self) -> &'static str {
        match self {
            Self::HealthyInProgress => "healthy_in_progress",
            Self::AwaitingSignal { .. } => "awaiting_signal",
            Self::SleepingTimer { .. } => "sleeping_timer",
            Self::PendingChild { .. } => "pending_child",
            Self::ActivityRetrying { .. } => "activity_retrying",
            Self::ActivityDeferred { .. } => "activity_deferred",
            Self::ActivityNoWorker { .. } => "activity_no_worker",
            Self::ActivityCircuitOpen { .. } => "activity_circuit_open",
            Self::ActivityRateLimited { .. } => "activity_rate_limited",
            Self::ActivityRateLimitBucketMissing { .. } => "activity_rate_limit_bucket_missing",
            Self::ActivityConcurrencyDeferred { .. } => "activity_concurrency_deferred",
            Self::ActivityQueuePaused { .. } => "activity_queue_paused",
            Self::ActivityPaused { .. } => "activity_paused",
            Self::TimerOverdue { .. } => "timer_overdue",
            Self::AwaitingExternalHandoff { .. } => "awaiting_external_handoff",
            Self::Paused { .. } => "paused",
            Self::NonDeterminismBlocked { .. } => "non_determinism_blocked",
            Self::AwaitingReplayWait { .. } => "awaiting_replay_wait",
            Self::WorkflowNoWorker { .. } => "workflow_no_worker",
            Self::WorkflowQueuePaused { .. } => "workflow_queue_paused",
            Self::NoPendingWork => "no_pending_work",
        }
    }

    /// The triage-level health this cause implies.
    ///
    /// It depends on the cause alone, never on the age of the last event. So
    /// a long durable sleep can never read as a stall (issue #809 AC4).
    #[must_use]
    pub const fn health(&self) -> ExecutionHealth {
        match self {
            // Progressing, or self-healing without intervention.
            //
            // A HALF-OPEN breaker belongs here. A probe is admissible now, and
            // success closes it. So it "clears without intervention", which is
            // the `Healthy` contract and what its summary tells the operator.
            // Only an OPEN breaker actually fast-fails every dispatch, so it
            // falls through to the stalled arm below. This arm must stay ABOVE
            // the catch-all `ActivityCircuitOpen { .. }` for the phase split to
            // bind.
            Self::HealthyInProgress
            | Self::SleepingTimer { .. }
            | Self::PendingChild { .. }
            | Self::ActivityRetrying { .. }
            | Self::ActivityDeferred { .. }
            | Self::ActivityRateLimited { .. }
            | Self::ActivityConcurrencyDeferred { .. }
            | Self::ActivityCircuitOpen {
                phase: BlockingCircuitPhase::HalfOpen,
                ..
            } => ExecutionHealth::Healthy,
            // Waiting on a party outside the engine.
            Self::AwaitingSignal { .. }
            | Self::AwaitingExternalHandoff { .. }
            | Self::AwaitingReplayWait { .. }
            | Self::Paused { .. }
            | Self::ActivityQueuePaused { .. }
            | Self::ActivityPaused { .. }
            | Self::WorkflowQueuePaused { .. } => ExecutionHealth::BlockedExternal,
            // Issue #1193: an ORGANICALLY-TRIPPED open breaker admits a
            // recovery probe on its own cooldown timer -- no human clears it
            // faster. But it is not `Healthy` either: no dispatch runs
            // until then. In fail-fast mode each one fails NON-RETRYABLY
            // (issue #369's `ActivityFailure::circuit_open`). In defer mode
            // (the default since issue #1809) each one waits in `PENDING`.
            // Neither is progress. This arm MUST stay above the
            // `ActivityCircuitOpen { .. }` catch-all below for the split to
            // bind. It must also stay below the HalfOpen arm above. HalfOpen
            // is the one case that clears with no fast-fail at all.
            //
            // Keyed on `forced_open`, NOT on `cooldown_until.is_some()`
            // (PR #1365). `CircuitBreakerPolicy::new` accepts any
            // `std::time::Duration`. An organically-tripped breaker configured
            // with a cooldown outside jiff's representable range ALSO
            // reports `cooldown_until: None`. By that field alone it is
            // indistinguishable from a forced-open one.
            // `forced_open` is sourced straight from the registry's own flag,
            // so it stays correct even when the display deadline cannot be
            // constructed.
            Self::ActivityCircuitOpen {
                phase: BlockingCircuitPhase::Open,
                forced_open: false,
                ..
            } => ExecutionHealth::Degraded,
            // Nothing will move this forward without a human. The remaining
            // `ActivityCircuitOpen` shape reaching this catch-all is
            // `Open { forced_open: true }` -- operator-forced, admits no
            // probe on any timer, and needs an explicit `force-close`.
            Self::ActivityNoWorker { .. }
            | Self::ActivityRateLimitBucketMissing { .. }
            | Self::WorkflowNoWorker { .. }
            | Self::TimerOverdue { .. }
            | Self::NonDeterminismBlocked { .. }
            | Self::ActivityCircuitOpen { .. }
            | Self::NoPendingWork => ExecutionHealth::Stalled,
        }
    }
}

/// The observable phase of a pending activity's circuit breaker, as read
/// read-only from the in-process registry.
///
/// Only the two dispatch-blocking phases are represented; a closed (or absent)
/// breaker contributes nothing and is modelled as `None` at the call site.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum BlockingCircuitPhase {
    /// Tripped: dispatch short-circuits until the cooldown elapses.
    Open,
    /// Cooldown elapsed: a single probe dispatch is admitted.
    HalfOpen,
}
