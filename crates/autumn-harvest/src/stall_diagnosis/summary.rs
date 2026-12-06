//! The one-line human summary of a verdict.

use super::blocked_on::{BlockedOn, BlockingCircuitPhase};

#[must_use]
/// Render an activity row's name for a human summary, or a neutral phrase
/// when `harvest_task_queue.activity_name` is NULL.
fn activity_phrase(activity_name: Option<&String>) -> String {
    activity_name.map_or_else(
        || "a pending activity".to_string(),
        |name| format!("activity '{name}'"),
    )
}

/// What an organically open breaker does to dispatch until its cooldown ends.
const CIRCUIT_OPEN_EFFECT: &str = "no dispatch of this activity runs until then -- by \
     default each one waits in PENDING (issue #1809), and in fail-fast mode each one fails \
     as non-retryable (issue #369) -- so this is not progress";

/// Summarize the activity-row causes of [`summarize`].
///
/// Split out purely so [`summarize`] stays within the function-length lint
/// budget; the two together are exhaustive over [`BlockedOn`].
fn summarize_activity_cause(blocked: &BlockedOn) -> Option<String> {
    Some(match blocked {
        BlockedOn::ActivityRetrying {
            activity_name,
            attempt,
            next_attempt_at,
            ..
        } => {
            let who = activity_phrase(activity_name.as_ref());
            next_attempt_at.map_or_else(
                || format!("{who} is in retry backoff after attempt {attempt}"),
                |at| {
                    let at = crate::time::utc_display(at);
                    format!(
                        "{who} is in retry backoff after attempt {attempt}; next attempt at {at}"
                    )
                },
            )
        }
        BlockedOn::ActivityDeferred {
            activity_name,
            next_attempt_at,
        } => {
            let who = activity_phrase(activity_name.as_ref());
            let next_attempt_at = crate::time::utc_display(*next_attempt_at);
            format!(
                "{who} was deferred by the dispatcher with no failure recorded \
                     (rate limit, session capacity, or capability miss); \
                     next attempt at {next_attempt_at}"
            )
        }
        BlockedOn::ActivityNoWorker {
            queue,
            activity_name,
        } => format!(
            "no live worker is polling queue '{queue}', so {} will never be claimed",
            activity_phrase(activity_name.as_ref())
        ),
        BlockedOn::ActivityCircuitOpen {
            activity_name,
            phase: BlockingCircuitPhase::HalfOpen,
            ..
        } => format!(
            "the circuit breaker for activity '{activity_name}' is half-open; a probe is \
                 admitted now and it closes on success, with no operator action"
        ),
        // Forced vs organic is decided by `forced_open` -- the registry's own
        // flag -- NOT by whether `cooldown_until` could be computed. An
        // organically-tripped breaker configured with a cooldown outside
        // jiff's representable range also reports no `cooldown_until`
        // (issue #1193). So that field alone cannot tell the two apart. The
        // messages below still land on the right one.
        BlockedOn::ActivityCircuitOpen {
            activity_name,
            forced_open: true,
            ..
        } => format!(
            "the circuit breaker for activity '{activity_name}' is open and \
                 operator-forced; it needs an explicit force-close"
        ),
        BlockedOn::ActivityCircuitOpen {
            activity_name,
            cooldown_until,
            ..
        } => cooldown_until.map_or_else(
            || {
                format!(
                    "the circuit breaker for activity '{activity_name}' is open and will \
                         automatically admit a recovery probe once its cooldown elapses -- no \
                         operator action needed to clear it faster (its exact deadline could \
                         not be computed); but {CIRCUIT_OPEN_EFFECT}"
                )
            },
            |until| {
                let until = crate::time::utc_display(until);
                format!(
                    "the circuit breaker for activity '{activity_name}' is open and will \
                         automatically admit a recovery probe at {until} -- no operator action \
                         needed to clear it faster; but {CIRCUIT_OPEN_EFFECT}"
                )
            },
        ),
        BlockedOn::ActivityRateLimited { key, activity_name } => format!(
            "rate-limit bucket '{key}' is exhausted, deferring {}",
            activity_phrase(activity_name.as_ref())
        ),
        BlockedOn::ActivityRateLimitBucketMissing { key, activity_name } => format!(
            "rate-limit bucket '{key}' has no row, so {} can never be claimed; \
                 the claim gate requires the bucket to exist and nothing refills a \
                 missing row -- re-register the bucket or remove the rate limit",
            activity_phrase(activity_name.as_ref())
        ),
        BlockedOn::ActivityConcurrencyDeferred { key, activity_name } => format!(
            "concurrency key '{key}' is at its cap, deferring {}",
            activity_phrase(activity_name.as_ref())
        ),
        BlockedOn::ActivityQueuePaused {
            queue,
            activity_name,
        } => format!(
            "queue '{queue}' is paused by an operator, holding {}",
            activity_phrase(activity_name.as_ref())
        ),
        // Not an activity-row cause -- `summarize` handles it itself. `None`
        // here, not a call back into `summarize`, keeps the two functions
        // from recursing into each other. A variant new to BOTH catch-alls
        // gets a readable fallback instead of a stack overflow.
        _ => return None,
    })
}

/// A one-sentence, human-readable rendering of a verdict, for CLI output and
/// the response's `summary` field.
#[must_use]
pub fn summarize(blocked: &BlockedOn) -> String {
    match blocked {
        BlockedOn::ActivityPaused { activity_name } => format!(
            "an operator has paused activity type '{activity_name}', so it is \
                 held on every queue on this shard until the pause is lifted"
        ),
        BlockedOn::HealthyInProgress => {
            "work is in progress; nothing is blocking this execution".to_string()
        }
        BlockedOn::AwaitingSignal { signal_name, .. } => {
            format!("waiting for signal '{signal_name}' to be sent")
        }
        BlockedOn::SleepingTimer { fires_at } => {
            format!(
                "sleeping on a durable timer until {}",
                crate::time::utc_display(*fires_at)
            )
        }
        BlockedOn::PendingChild {
            child_exec_id,
            child_state,
        } => format!("waiting on child workflow {child_exec_id} (state {child_state})"),
        BlockedOn::TimerOverdue {
            fires_at,
            overdue_by_seconds,
        } => format!(
            "a durable timer was due at {} ({overdue_by_seconds}s ago) but nothing fired \
             it — the owning workflow task was never claimed",
            crate::time::utc_display(*fires_at)
        ),
        BlockedOn::AwaitingExternalHandoff {
            token,
            activity_name,
        } => format!(
            "{} was handed off to an external system and is awaiting completion of token {token}",
            activity_phrase(activity_name.as_ref())
        ),
        BlockedOn::Paused { actor, .. } => actor.as_ref().map_or_else(
            || "this execution is paused by an operator".to_string(),
            |actor| format!("this execution is paused by an operator ({actor})"),
        ),
        BlockedOn::AwaitingReplayWait {
            wait_kind, name, ..
        } => name.as_ref().map_or_else(
            || format!("parked on a durable {wait_kind} wait"),
            |name| format!("parked on a durable {wait_kind} wait ({name})"),
        ),
        BlockedOn::WorkflowNoWorker { queue } => format!(
            "no live worker is polling workflow task queue '{queue}', so this run's own decision \
             cycle can never be claimed"
        ),
        BlockedOn::WorkflowQueuePaused { queue } => format!(
            "an operator has paused workflow task queue '{queue}', so this run's own decision \
             cycle will not be claimed until the pause is lifted"
        ),
        BlockedOn::NoPendingWork => "this execution has no pending work of any kind; its \
             workflow task may have been lost"
            .to_string(),
        BlockedOn::NonDeterminismBlocked {
            since,
            reason,
            block_count,
        } => format!(
            "replay detected non-determinism, so the engine blocked this run at {} \
             (block #{block_count}) rather than failing it; it stays blocked until the \
             divergent build is rolled back{}",
            crate::time::utc_display(*since),
            reason
                .as_ref()
                .map_or_else(String::new, |r| format!(" -- recorded divergence: {r}"))
        ),
        // Activity-row causes are summarized by a dedicated helper so this
        // function stays within the line-length lint budget as variants grow.
        // The helper returns `None` for anything it does not own. The fallback
        // keeps this function total. A variant added to neither match still
        // yields a readable line instead of recursing forever.
        activity_cause => summarize_activity_cause(activity_cause)
            .unwrap_or_else(|| format!("blocked on {}", activity_cause.kind())),
    }
}
