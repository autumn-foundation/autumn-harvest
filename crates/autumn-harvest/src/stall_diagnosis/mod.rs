//! Per-execution stall diagnosis — the root-cause classifier (issue #809).
//!
//! Issue #486 answers *"which runs look stalled?"* with a coarse
//! [`StallReason`](https://github.com/autumn-foundation/autumn-harvest/issues/486)
//! bucket, and `GET /workflows/{id}/stack` lists the raw pending items. Neither
//! answers the question that drives MTTR. **Is this a healthy wait or a
//! pathological stall? If it is stalled, what is the actionable root cause?**
//!
//! The killer case is a pending activity. That single bucket hides these
//! states:
//!
//! - "running normally"
//! - "in retry backoff"
//! - "**no live worker is polling this queue**"
//! - "**its circuit breaker is open**"
//! - "**it is rate-limited / concurrency deferred**"
//! - "**an operator paused the queue**"
//!
//! Without this module, a verdict means correlating four endpoints
//! by hand under incident pressure. Those are `/stack`, `/workers/health`,
//! `/admin/circuits` and `/admin/rate-limits` + `/admin/concurrency`, plus
//! task-queue retry timing.
//!
//! This module is the **pure** half of the answer. It takes already-gathered
//! facts and collapses them into one discriminated [`BlockedOn`] verdict plus
//! a triage-level [`ExecutionHealth`]. The facts are the replay-derived wait
//! set, per-queue worker liveness and the in-process circuit snapshot. They
//! also include rate-limit / concurrency saturation, queue pause state, and
//! the task row's own retry timing.
//!
//! It performs **no I/O**: no database access, no event append, no task-queue
//! mutation, no `WorkflowEvent` variant, and no migration. Every function here
//! is unit-testable without a database, which is exactly what issue #809 asks
//! for. The plugin's `GET /api/harvest/workflows/{id}/diagnose` handler gathers
//! the inputs shard-locally and calls [`classify_execution`].
//!
//! ## Precedence
//!
//! A run can be blocked by several things at once, but an operator needs **one**
//! actionable answer. The ladder is:
//!
//! 1. terminal execution — nothing to diagnose
//! 2. [`BlockedOn::Paused`] — an operator deliberately parked this run
//! 3. the **worst** verdict across every pending activity (see
//!    [`activity_precedence`]), with one narrow exception (issue #1193). A
//!    [`Degraded`](ExecutionHealth::Degraded) activity verdict yields to the
//!    run's OWN workflow task if THAT is hard-blocked (an operator-paused
//!    queue or no live poller). A frozen decision cycle is worse than one
//!    activity self-resolving into failure. Every other activity health keeps
//!    the activity-first order.
//! 4. an external handoff, then a pending child, then an awaited signal, then
//!    a sleeping timer. This mirrors the `StallReason` order of issue #486, so
//!    the two surfaces agree about which category "wins".
//! 5. [`BlockedOn::NoPendingWork`]
//!
//! Within the activity bucket the ladder is ordered by **how hard the
//! impediment is to clear**. So the verdict names the thing an operator must
//! act on, not the thing that self-heals soonest:
//!
//! `queue_paused` > `activity_paused` > `no_worker` >
//! `rate_limit_bucket_missing` > `circuit_open` (forced-open) >
//! `circuit_open` (organic) > `circuit_open` (half-open) >
//! `concurrency_deferred` > `rate_limited` > `retrying` > healthy.
//!
//! The three circuit-open shapes are deliberately ranked by health severity
//! rather than sharing one tier (issue #1193). A forced-open breaker outranks
//! an organically-tripped one, which in turn outranks a half-open one. Each
//! pair used to share a tier while also sharing a health value, so a tie was
//! inconsequential. But `Degraded` splits `Stalled` from `Healthy` down the
//! middle. A same-rank tie between two differently-healthed shapes could then
//! let the fold silently pick the milder one, purely by row order. The milder
//! one would hide a genuinely worse condition elsewhere in the same fan-out.
//!
//! In particular `no_worker` outranks `retrying`. A task in retry backoff on a
//! queue with no live poller will **never** run. A "retrying" verdict tells
//! the operator to wait for a retry that cannot happen.
//!
//! ## Health mapping
//!
//! [`ExecutionHealth`] is the one-word triage answer:
//!
//! - [`Healthy`](ExecutionHealth::Healthy) — progressing, or blocked on
//!   something that self-heals with no intervention. Examples are retry
//!   backoff, a rate-limit refill, a concurrency slot, a durable timer, and a
//!   child that is itself running.
//! - [`BlockedExternal`](ExecutionHealth::BlockedExternal) — waiting on a party
//!   outside the engine: a human signal, an external-handoff callback, or an
//!   operator's own pause. Expected, not a page.
//! - [`Stalled`](ExecutionHealth::Stalled) — needs a human now. No worker
//!   polls the queue, or an operator-forced circuit breaker is open. Or a
//!   `RUNNING` execution has no pending work at all, which indicates executor
//!   loss or a lost task.
//! - [`Degraded`](ExecutionHealth::Degraded) — will move on its own, but not
//!   toward success: an organically-tripped circuit breaker (issue #1193).
//!   The cooldown admits a recovery probe with no human involved, but no
//!   dispatch runs until then. By default each one waits in `PENDING` (issue
//!   #1809). In fail-fast mode each one fails **non-retryably** (issue #369).
//!   Neither is progress. `Stalled` stays reserved for the operator-forced
//!   open, where a human must `force-close` it. `Healthy` is wrong too: an
//!   operator must not be told "healthy" about a run heading for a terminal
//!   `ActivityFailed`. See [`BlockedOn::health`] for the full three-way
//!   phase split.
//! - [`Terminal`](ExecutionHealth::Terminal) — the run already finished.
//!
//! A long sleep is **not** a stall. Health comes only from the verdict, never
//! from the age of the last event. So a workflow sleeping on a month-long
//! timer stays `healthy` (issue #809 AC4).

mod activity;
mod blocked_on;
mod execution;
mod facts;
mod health;
mod stall_reason;
mod summary;
mod workflow_task;

pub use activity::{
    activity_circuit_currently_blocks, activity_precedence, classify_pending_activity,
};
pub use blocked_on::{BlockedOn, BlockingCircuitPhase};
pub use execution::{TIMER_OVERDUE_GRACE_SECONDS, classify_execution};
pub use facts::{
    AwaitedSignalFacts, DiagnosisInputs, ExternalHandoffFacts, NdBlockFacts, PendingActivityFacts,
    PendingChildFacts, PendingTimerFacts, ReplayWaitFacts, WorkflowTaskFacts,
};
pub use health::ExecutionHealth;
pub use stall_reason::{StallFacts, StallReason};
pub use summary::summarize;
pub use workflow_task::{
    classify_workflow_task, workflow_task_hard_impediment, workflow_wake_was_missed,
};

#[cfg(test)]
mod tests;
