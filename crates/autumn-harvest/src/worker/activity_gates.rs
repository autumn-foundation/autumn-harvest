//! The gates in front of an activity attempt: retry budget, adaptive limit, timeouts and claim shares.

use super::activity_start::{claim_of_task, log_lease_lost};
use super::config::DbPool;
use super::registry::HandlerRegistry;
use super::retry_timing::task_attempt;
use crate::error::{HarvestError, HarvestResult};
use crate::info::ActivityInfo;
use crate::models::TaskQueueItem;
use crate::queue;
use crate::queue::TaskType;
use crate::telemetry::ClaimKind;
use diesel_async::AsyncPgConnection;
use std::time::Duration;

/// Outcome of the retry budget gate in `process_activity_task` (issue #1793).
pub(super) enum RetryBudgetGate {
    /// Run the attempt. Release the ticket if the attempt does not run.
    Run(Option<crate::retry_budget::BudgetTicket>),
    /// Do not run the retry. Defer it to this wake-up time. Cancel the
    /// reservation if the deferral is not persisted.
    Defer(
        std::time::Instant,
        Option<crate::retry_budget::SlotReservation>,
    ),
}

/// Whether the retry budget gates this attempt (issue #1793).
///
/// A `None` token is a circuit short-circuit. It never reaches the
/// dependency, so the budget ignores it. A half-open probe that is a retry
/// is the breaker's recovery signal, so the budget never defers it. A probe
/// that is a first attempt still goes through the gate, so its deposit
/// counts.
pub(super) fn retry_budget_gates(
    circuit_token: Option<crate::circuit_breaker::DispatchToken>,
    is_retry: bool,
) -> bool {
    circuit_token.is_some_and(|token| !(token.is_probe() && is_retry))
}

/// Whether the adaptive limit gates this attempt (issue #1836).
///
/// A `None` token is a circuit short-circuit. It never reaches the
/// dependency, so it takes no slot. A half-open probe is the breaker's
/// recovery signal, so the limit never defers it.
pub(super) const fn adaptive_limit_gates(
    circuit_token: Option<crate::circuit_breaker::DispatchToken>,
) -> bool {
    match circuit_token {
        Some(token) => !token.is_probe(),
        None => false,
    }
}

/// The adaptive limit sample for one attempt (issue #1836).
///
/// - A fault of the worker, such as a panic, gives no sample. This holds
///   even past the deadline. `error_type` names the fault.
/// - An attempt that timed out (`timed_out`) is overload. A hung dependency
///   is the classic overload signal.
/// - A retryable failure is overload.
/// - A success is an answer.
/// - A non-retryable failure gives no sample. It is often fast, and its
///   latency would pull the baseline down.
/// - Any other cancelled attempt (`outcome` is `None`) gives no sample.
pub(super) fn limit_sample_outcome(
    outcome: Option<crate::circuit_breaker::AttemptOutcome>,
    error_type: Option<&str>,
    timed_out: bool,
) -> Option<crate::adaptive_limit::SampleOutcome> {
    use crate::adaptive_limit::SampleOutcome;
    use crate::circuit_breaker::AttemptOutcome;
    // A worker fault gives no sample, even past the deadline.
    if error_type.is_some_and(is_worker_local_failure) {
        return None;
    }
    if timed_out {
        return Some(SampleOutcome::Overloaded);
    }
    match outcome {
        Some(AttemptOutcome::RetryableFailure) => Some(SampleOutcome::Overloaded),
        Some(AttemptOutcome::Success) => Some(SampleOutcome::Answered),
        Some(AttemptOutcome::NonRetryableFailure) | None => None,
    }
}

/// Whether an attempt ran past its deadline (issue #1836).
///
/// `deadline` and `started_at` both come from the database clock, so their
/// difference is the attempt budget. `elapsed` runs on this host's monotonic
/// clock from the claim. A host clock skew therefore cannot change the
/// answer. The timeout scanner also judges the deadline by the database
/// clock.
pub(super) fn past_attempt_deadline(
    deadline: Option<jiff::Timestamp>,
    started_at: Option<jiff::Timestamp>,
    elapsed: Duration,
) -> bool {
    let (Some(deadline), Some(started_at)) = (deadline, started_at) else {
        return false;
    };
    // A deadline before the claim leaves no budget.
    let budget = std::time::Duration::try_from(deadline - started_at).unwrap_or(Duration::ZERO);
    elapsed >= budget
}

/// What the worker knows about whether an attempt timed out (issue #1836).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum TimeoutCheck {
    /// The attempt did not time out.
    NotTimedOut,
    /// The attempt ran past its deadline.
    TimedOut,
    /// The attempt ran past the deadline that it read at the claim. A
    /// resume can move `schedule_to_close_at`, so read the current one.
    RecheckDeadline,
    /// The timeout scanner may have taken the claim. Read the task row.
    ReadRow,
}

/// Where an attempt ended against the deadline that it read at the claim
/// (issue #1836).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum AttemptEnd {
    /// The attempt ended before its deadline.
    InTime,
    /// The attempt ended past a deadline that cannot move.
    PastFixed,
    /// The attempt ended past a deadline that a resume can move. Only
    /// `schedule_to_close_at` moves.
    PastMovable,
}

impl AttemptEnd {
    pub(super) const fn new(past_deadline: bool, deadline_may_move: bool) -> Self {
        match (past_deadline, deadline_may_move) {
            (false, _) => Self::InTime,
            (true, false) => Self::PastFixed,
            (true, true) => Self::PastMovable,
        }
    }
}

/// Decide what to check for a timeout of one attempt (issue #1836).
///
/// - A sealed transactional success held its claim when it committed, so it
///   did not time out.
/// - An attempt that ends after its deadline timed out, even when the
///   handler returned before the cancel observer saw the lost claim.
/// - A resume after a pause can move `schedule_to_close_at` forward. So
///   when the deadline can move, a late attempt reads the current one.
/// - When the claim may be lost, the task row tells. The timeout scanner
///   writes its timeout error there.
pub(super) const fn timeout_check(
    committed_transactionally: bool,
    end: AttemptEnd,
    claim_may_be_lost: bool,
) -> TimeoutCheck {
    if committed_transactionally {
        return TimeoutCheck::NotTimedOut;
    }
    match end {
        AttemptEnd::PastMovable => TimeoutCheck::RecheckDeadline,
        AttemptEnd::PastFixed => TimeoutCheck::TimedOut,
        AttemptEnd::InTime if claim_may_be_lost => TimeoutCheck::ReadRow,
        AttemptEnd::InTime => TimeoutCheck::NotTimedOut,
    }
}

/// Whether the timeout scanner may have taken the claim of an attempt
/// (issue #1836).
///
/// A cancel can mean a lost claim. A heartbeat timeout can fire before the
/// attempt deadline, and a handler can answer before the cancel observer
/// sees that loss. The heartbeat budget starts at the claim in the
/// database, and the claim reaches this worker after an unbounded delay.
/// So a task with a heartbeat timeout always reads the row.
pub(super) const fn claim_may_be_lost(was_cancelled: bool, has_heartbeat_timeout: bool) -> bool {
    was_cancelled || has_heartbeat_timeout
}

/// Whether an attempt timed out (issue #1836). See [`timeout_check`].
///
/// For [`TimeoutCheck::ReadRow`] and [`TimeoutCheck::RecheckDeadline`],
/// the function reads the task row. `None` means the acquire or the read
/// failed, so the answer is unknown and the attempt gives no sample.
///
/// `past_deadline` tells whether the attempt ended past the deadline that
/// a given `schedule_to_close_at` sets.
pub(super) async fn attempt_timed_out(
    pool: &DbPool,
    claim: &queue::TaskClaim,
    activity_name: &str,
    check: TimeoutCheck,
    past_deadline: impl FnOnce(Option<jiff::Timestamp>) -> bool,
) -> Option<bool> {
    if let TimeoutCheck::NotTimedOut | TimeoutCheck::TimedOut = check {
        return Some(check == TimeoutCheck::TimedOut);
    }
    let Ok(mut conn) = crate::pool::acquire_within_pool_bound(pool).await else {
        return None;
    };
    if check == TimeoutCheck::RecheckDeadline {
        return timed_out_from_deadline(
            queue::task_deadline_for_claim(&mut conn, claim).await,
            activity_name,
            past_deadline,
        );
    }
    timed_out_from_row(
        queue::task_status_for_claim(&mut conn, claim).await,
        activity_name,
    )
}

/// Read a timeout from the current deadline of one late attempt (issue
/// #1836).
///
/// - The scanner's timeout error on a lost claim is a timeout.
/// - Otherwise the current `schedule_to_close_at` decides. A resume can
///   have moved it past the end of the attempt.
/// - A missing row gives no new evidence, so the late end stays a timeout.
/// - A failed read is unknown.
fn timed_out_from_deadline(
    read: HarvestResult<Option<queue::TaskDeadline>>,
    activity_name: &str,
    past_deadline: impl FnOnce(Option<jiff::Timestamp>) -> bool,
) -> Option<bool> {
    match read {
        Err(_) => None,
        Ok(None) => Some(true),
        Ok(Some(row)) => {
            let scanner_timeout = !row.claim_held
                && row
                    .error
                    .as_deref()
                    .is_some_and(|error| is_attempt_timeout_error(error, activity_name));
            Some(scanner_timeout || past_deadline(row.schedule_to_close_at))
        }
    }
}

/// Read a timeout from the task row of one attempt (issue #1836).
///
/// A lost claim with the scanner's timeout error for this activity is a
/// timeout. A held claim, another error or a missing row is not. A failed
/// read is unknown.
fn timed_out_from_row(
    read: HarvestResult<Option<(String, Option<String>, bool)>>,
    activity_name: &str,
) -> Option<bool> {
    match read {
        Err(_) => None,
        Ok(Some((_, Some(error), false))) => Some(is_attempt_timeout_error(&error, activity_name)),
        Ok(_) => Some(false),
    }
}

/// Whether a claim's exclusion list marked `activity_name` as saturated
/// (issue #1836), or as held by a cost signal (autumn#1720).
///
/// The by-id claim keeps this answer. The limiter state can change between
/// the claim and the decision about its reference.
pub(super) fn excluded_as_saturated(exclusions: &[String], activity_name: &str) -> bool {
    exclusions
        .iter()
        .any(|name| name.strip_prefix(queue::SATURATED_ACTIVITY_MARKER) == Some(activity_name))
}

/// Whether a task-row error is a timeout of one activity attempt (issue
/// #1836). The timeout scanner writes `HarvestError::Timeout` as text.
fn is_attempt_timeout_error(error: &str, activity_name: &str) -> bool {
    use crate::error::TimeoutType;
    [
        TimeoutType::Heartbeat,
        TimeoutType::StartToClose,
        TimeoutType::ScheduleToClose,
    ]
    .into_iter()
    .any(|timeout_type| {
        error
            == HarvestError::Timeout {
                timeout_type,
                task_name: activity_name.to_owned(),
            }
            .to_string()
    })
}

/// Whether a failure type is a fault of the worker, not of the dependency
/// (issue #1836).
fn is_worker_local_failure(error_type: &str) -> bool {
    if error_type == crate::failure::ERROR_TYPE_HANDLER_PANIC {
        return true;
    }
    // A WASM engine fault, such as a spent fuel budget or a guest trap, is
    // not pressure from a dependency.
    #[cfg(feature = "wasm-activities")]
    if [
        crate::failure::ERROR_TYPE_WASM_MODULE_UNAVAILABLE,
        crate::failure::ERROR_TYPE_WASM_MODULE_INVALID,
        crate::failure::ERROR_TYPE_WASM_MODULE_LOOKUP_FAILED,
        crate::failure::ERROR_TYPE_RESOURCE_EXHAUSTED,
        crate::failure::ERROR_TYPE_WASM_TRAP,
        crate::failure::ERROR_TYPE_SANDBOX_DENIED,
        crate::failure::ERROR_TYPE_WASM_OUTPUT_TOO_LARGE,
        crate::failure::ERROR_TYPE_WASM_JOURNAL_DIVERGENCE,
    ]
    .contains(&error_type)
    {
        return true;
    }
    // A sandbox fault, such as a host without KVM or a broken guest, is not
    // pressure from a dependency either.
    #[cfg(feature = "sandbox-activities")]
    if [
        crate::failure::ERROR_TYPE_SANDBOX_DENIED,
        crate::failure::ERROR_TYPE_SANDBOX_UNAVAILABLE,
        crate::failure::ERROR_TYPE_SANDBOX_PROTOCOL_VIOLATION,
        crate::failure::ERROR_TYPE_SANDBOX_CANCELLED,
    ]
    .contains(&error_type)
    {
        return true;
    }
    false
}

/// The registered activities whose requirements these worker labels do not
/// meet.
///
/// # Errors
///
/// Returns [`HarvestError::Config`] for an invalid requirement, or for a
/// name that starts with [`queue::SATURATED_ACTIVITY_MARKER`].
pub(super) fn ineligible_activities(
    registry: &HandlerRegistry,
    labels: &std::collections::HashMap<String, String>,
) -> HarvestResult<Vec<String>> {
    let mut ineligible_activities = Vec::new();
    for activity in registry.activities.values() {
        // The claim reads a `$6` entry that starts with the marker as a
        // saturated type (issue #1836). A registered name must not start
        // with it.
        if activity.name.starts_with(queue::SATURATED_ACTIVITY_MARKER) {
            return Err(HarvestError::Config(format!(
                "activity name {:?} starts with a reserved control character",
                activity.name
            )));
        }
        if let Some(requires) = activity.requires {
            let reqs = crate::eligibility::parse_requirements(requires).map_err(|err| {
                HarvestError::Config(format!(
                    "Invalid requirements for activity {}: {}",
                    activity.name, err
                ))
            })?;
            if !crate::eligibility::matches_requirements(&reqs, labels) {
                ineligible_activities.push(activity.name.to_string());
            }
        }
    }
    Ok(ineligible_activities)
}

/// The permits per kind that one batch claim takes.
///
/// A kind with no free permit takes no part, since the claim does not admit
/// it. The batch must fit every admitted kind, so the result is the smaller
/// free count, capped at `max`. With no free permit of either kind, or a
/// `max` of 0, the result is 1.
///
/// The count is not divided by the claim loops. One statement for eight rows
/// costs about 1.2 times one statement for one row. So one loop that claims
/// every free permit costs less than two loops that claim half each.
/// [`claim_wakes_peer`] adds a second loop where one is not enough.
///
/// `formal/verus/src/claim_batch.rs` proves that each allowed kind has a
/// permit for every row. Change that mirror with this function.
pub(super) const fn claim_batch_size(workflow: usize, activity: usize, max: usize) -> usize {
    let rows = if workflow == 0 || (activity != 0 && activity < workflow) {
        activity
    } else {
        workflow
    };
    if rows == 0 || max == 0 {
        1
    } else if rows <= max {
        rows
    } else {
        max
    }
}

/// Whether a claim wakes one more claim loop.
///
/// `claimed` is the row count of the claim. `free` is the larger free permit
/// count of the kinds that the poll may claim, after the claim. `cap` is the
/// most rows of one claim of this worker.
///
/// - An empty claim wakes no loop.
/// - With one row per claim, each success wakes a loop. One loop then holds
///   one row per round trip, so a second loop adds throughput.
/// - With batches, a claim wakes a loop only when half a batch of permits is
///   free. With fewer permits, two loops only split one batch into two
///   statements.
///
/// A short batch wakes a loop too. It does not show that the queue is empty.
/// A key can cut a batch. Rows that this worker cannot claim can fill the
/// claim window. Another shard can hold rows.
///
/// `formal/verus/src/claim_batch.rs` proves the bounds of the rule. Change
/// that mirror with this function.
pub(super) const fn claim_wakes_peer(claimed: usize, free: usize, cap: usize) -> bool {
    if claimed == 0 {
        false
    } else if cap <= 1 {
        true
    } else {
        free >= cap - cap / 2
    }
}

/// The claim kind of the one duration sample of a batch statement.
///
/// A batch statement gives one sample for all its rows. The sample reads as
/// a workflow claim when any row is a workflow task. So a batch of both
/// kinds adds no activity sample, and a sample count is a statement count,
/// not a row count. `harvest.queue.dispatched` counts each row.
pub(super) fn batch_claim_kind<'a>(task_types: impl IntoIterator<Item = &'a str>) -> ClaimKind {
    if task_types
        .into_iter()
        .any(|task_type| task_type == TaskType::Workflow.as_str())
    {
        ClaimKind::Workflow
    } else {
        ClaimKind::Activity
    }
}

/// The activity names that a claim must skip (issue #1836).
///
/// These are the names with unmet requirements, plus the types at their
/// adaptive limit. A saturated type carries
/// [`queue::SATURATED_ACTIVITY_MARKER`], so the claim skips it even on a row
/// with capability requirements. `held` holds the types that a cost signal
/// holds (autumn#1720). They carry the marker already. The common case has
/// no saturated type and no held type, and allocates nothing.
pub(super) fn claim_exclusions<'a>(
    ineligible: &'a [String],
    held: &[String],
    saturated: Vec<String>,
) -> std::borrow::Cow<'a, [String]> {
    if saturated.is_empty() && held.is_empty() {
        return std::borrow::Cow::Borrowed(ineligible);
    }
    let mut names = ineligible.to_vec();
    names.extend_from_slice(held);
    names.extend(
        saturated
            .into_iter()
            .map(|name| format!("{}{name}", queue::SATURATED_ACTIVITY_MARKER)),
    );
    std::borrow::Cow::Owned(names)
}

/// Consult the retry budget for one claimed attempt.
///
/// A claim with `attempt > 1` is a retry. An orphan reclaim also raises
/// `attempt`, so a re-run after a crash counts as a retry too. A re-run loads
/// the dependency as a retry does.
pub(super) fn admit_retry_budget(
    registry: &HandlerRegistry,
    activity_name: &str,
    task: &TaskQueueItem,
) -> RetryBudgetGate {
    use crate::retry_budget::Admission;

    let is_retry = task_attempt(task) > 1;
    let now = std::time::Instant::now();
    // The budget registry publishes the `available` gauge itself, under its
    // lock. The worker counts a deferral only once the deferral persists.
    match registry.retry_budgets().admit(activity_name, is_retry, now) {
        Admission::Untracked => RetryBudgetGate::Run(None),
        Admission::Admitted { ticket, .. } => RetryBudgetGate::Run(Some(ticket)),
        Admission::Deferred {
            retry_after,
            reservation,
            ..
        } => RetryBudgetGate::Defer(now + retry_after, reservation),
    }
}

/// Settles a retry budget ticket for one attempt.
///
/// `commit` settles it once `ActivityStarted` is appended. A first attempt's
/// deposit counts only then. Every return before that point drops the guard
/// instead. That includes a rate-limit deferral, a no-op start and an error
/// from `?`. The drop releases the ticket.
pub(super) struct BudgetReleaseGuard<'a> {
    registry: &'a HandlerRegistry,
    activity_name: &'a str,
    ticket: Option<crate::retry_budget::BudgetTicket>,
}

impl<'a> BudgetReleaseGuard<'a> {
    pub(super) const fn new(registry: &'a HandlerRegistry, activity_name: &'a str) -> Self {
        Self {
            registry,
            activity_name,
            ticket: None,
        }
    }

    /// Holds `ticket` until [`Self::commit`] or the drop.
    pub(super) const fn hold(&mut self, ticket: Option<crate::retry_budget::BudgetTicket>) {
        self.ticket = ticket;
    }

    /// The attempt starts. A first attempt's deposit counts from here.
    pub(super) fn commit(&mut self) {
        let Some(ticket) = self.ticket.take() else {
            return;
        };
        self.registry
            .retry_budgets()
            .commit(self.activity_name, ticket, std::time::Instant::now());
    }
}

impl Drop for BudgetReleaseGuard<'_> {
    fn drop(&mut self) {
        let Some(ticket) = self.ticket.take() else {
            return;
        };
        self.registry.retry_budgets().release(
            self.activity_name,
            ticket,
            std::time::Instant::now(),
        );
    }
}

/// Defer a retry that the retry budget did not admit (issue #1793).
///
/// The row goes back to `PENDING` `retry_after` past the database clock. The
/// write lowers `attempt` again and keeps `error` and `crash_strikes`. Thus the
/// retry keeps its attempt number, its previous failure and its poison-pill
/// count. The write appends no event.
///
/// The claim debited a rate-limit token for an activity without a circuit
/// breaker. The retry does not run, so the token goes back. The function logs
/// a refund failure and does not return it, like a capability-miss refund.
///
/// The delay is computed just before the write, so time spent on the pool
/// connection or the refund is taken off. A slot that has passed by then is
/// replaced by a new one in `reservation`.
///
/// Returns `false` when the lease was lost, so the write changed nothing.
///
/// # Errors
///
/// Returns [`HarvestError::NotFound`] when `task` holds no claim, and a
/// database error when the write fails.
pub(super) async fn defer_retry_for_budget(
    conn: &mut AsyncPgConnection,
    budgets: &crate::retry_budget::RetryBudgetRegistry,
    activity_name: &str,
    task: &TaskQueueItem,
    activity: &ActivityInfo,
    wake_at: std::time::Instant,
    reservation: &mut Option<crate::retry_budget::SlotReservation>,
) -> HarvestResult<bool> {
    refund_claim_rate_limit_token(conn, task, activity, "retry-budget deferral").await;
    // The delay runs on the database clock. See `defer_claimed_retry_for_budget`.
    let delay = budgets.wake_delay(
        activity_name,
        wake_at,
        reservation,
        std::time::Instant::now(),
    );
    defer_unstarted_claim(conn, task, delay, "retry-budget deferral").await
}

/// Defer a claimed activity that the adaptive limit did not admit (issue
/// #1836).
///
/// The claim skips a type at its cap, so this runs only when a claim raced
/// past the cap. The write is the retry-budget deferral. It lowers `attempt`
/// again, keeps `error` and `crash_strikes`, and appends no event. The
/// claim-time rate-limit token goes back, as for a budget deferral.
///
/// Returns `false` when the lease was lost, so the write changed nothing.
async fn defer_for_adaptive_limit(
    conn: &mut AsyncPgConnection,
    task: &TaskQueueItem,
    activity: &ActivityInfo,
    delay: Duration,
) -> HarvestResult<bool> {
    refund_claim_rate_limit_token(conn, task, activity, "adaptive-limit deferral").await;
    defer_unstarted_claim(conn, task, delay, "adaptive-limit deferral").await
}

/// [`defer_for_adaptive_limit`] on a pooled connection (issue #1815). The
/// acquire and the write give one result, so the caller counts a failure of
/// either as a failed setup step.
///
/// # Errors
///
/// Returns a pool error when the acquire fails, [`HarvestError::NotFound`]
/// when `task` holds no claim, and a database error when the write fails.
pub(super) async fn defer_adaptive_limited_task(
    pool: &DbPool,
    task: &TaskQueueItem,
    activity: &ActivityInfo,
    delay: Duration,
) -> HarvestResult<bool> {
    let mut conn = crate::pool::acquire_within_pool_bound(pool).await?;
    defer_for_adaptive_limit(&mut conn, task, activity, delay).await
}

/// Put a task that an open breaker short-circuits back to `PENDING` on a
/// pooled connection (issues #1809, #1815). The acquire and the write give
/// one result, so the caller counts a failure of either as a failed setup
/// step.
///
/// # Errors
///
/// Returns a pool error when the acquire fails, [`HarvestError::NotFound`]
/// when `task` holds no claim, and a database error when the write fails.
pub(super) async fn defer_open_circuit_task(
    pool: &DbPool,
    task: &TaskQueueItem,
    delay: jiff::SignedDuration,
) -> HarvestResult<queue::ClaimWrite> {
    let mut conn = crate::pool::acquire_within_pool_bound(pool).await?;
    queue::defer_claimed_task_for_open_circuit(&mut conn, &claim_of_task(task)?, delay).await
}

/// Put a claimed activity that did not start back to `PENDING`, `delay`
/// past the database clock. See `queue::defer_claimed_retry_for_budget`.
///
/// Returns `false` when the lease was lost, so the write changed nothing. A
/// `delay` too large for a signed duration becomes 1 s.
///
/// # Errors
///
/// Returns [`HarvestError::NotFound`] when `task` holds no claim, and a
/// database error when the write fails.
pub(super) async fn defer_unstarted_claim(
    conn: &mut AsyncPgConnection,
    task: &TaskQueueItem,
    delay: Duration,
    write_name: &str,
) -> HarvestResult<bool> {
    let delay = jiff::SignedDuration::try_from(delay)
        .unwrap_or_else(|_| jiff::SignedDuration::from_secs(1));
    let write = queue::defer_claimed_retry_for_budget(conn, &claim_of_task(task)?, delay).await?;
    if write == queue::ClaimWrite::LeaseLost {
        log_lease_lost(task, write_name);
    }
    Ok(write == queue::ClaimWrite::Applied)
}

/// Give back the claim-time rate-limit token of an activity that does not
/// run. Only an activity without a circuit breaker debits at claim. The
/// function logs a refund failure and does not return it, like a
/// capability-miss refund.
async fn refund_claim_rate_limit_token(
    conn: &mut AsyncPgConnection,
    task: &TaskQueueItem,
    activity: &ActivityInfo,
    write_name: &str,
) {
    if activity.circuit_breaker.is_none()
        && let Some(key) = task.rate_limit_key.as_deref()
        && let Err(error) = queue::refund_rate_limit_token(conn, key).await
    {
        tracing::warn!(
            task_id = %task.id,
            rate_limit_key = %key,
            write = write_name,
            %error,
            "failed to refund the rate-limit token of a deferred activity"
        );
    }
}

#[cfg(test)]
mod retry_budget_gate_tests {
    use super::retry_budget_gates;
    use crate::circuit_breaker::{
        AttemptOutcome, CircuitBreakerRegistry, DispatchDecision, DispatchToken,
    };
    use crate::policy::CircuitBreakerPolicy;
    use std::collections::HashMap;
    use std::time::{Duration, Instant};

    /// A normal token, and a half-open probe token from a tripped breaker.
    fn tokens() -> (DispatchToken, DispatchToken) {
        let policy = CircuitBreakerPolicy::new(1, Duration::from_secs(30), Duration::from_secs(5));
        let reg = CircuitBreakerRegistry::new(HashMap::from([("act".to_owned(), policy)]));
        let t0 = Instant::now();
        let DispatchDecision::Allow { token: normal } = reg.on_dispatch("act", t0) else {
            panic!("a closed breaker allows");
        };
        let _ = reg.on_result("act", AttemptOutcome::RetryableFailure, normal, t0);
        let DispatchDecision::Allow { token: probe } =
            reg.on_dispatch("act", t0 + Duration::from_secs(6))
        else {
            panic!("the cooldown admits a probe");
        };
        assert!(probe.is_probe());
        (normal, probe)
    }

    #[test]
    fn a_short_circuit_is_never_gated() {
        assert!(!retry_budget_gates(None, false));
        assert!(!retry_budget_gates(None, true));
    }

    #[test]
    fn a_normal_dispatch_is_gated() {
        let (normal, _) = tokens();
        assert!(retry_budget_gates(Some(normal), false));
        assert!(retry_budget_gates(Some(normal), true));
    }

    /// A retry probe is exempt, but a first-attempt probe still deposits.
    #[test]
    fn only_a_retry_probe_is_exempt() {
        let (_, probe) = tokens();
        assert!(!retry_budget_gates(Some(probe), true));
        assert!(retry_budget_gates(Some(probe), false));
    }
}

#[cfg(test)]
mod adaptive_limit_gate_tests {
    use super::{adaptive_limit_gates, claim_exclusions, limit_sample_outcome};
    use crate::adaptive_limit::SampleOutcome;
    use crate::circuit_breaker::{
        AttemptOutcome, CircuitBreakerRegistry, DispatchDecision, DispatchToken,
    };
    use crate::policy::CircuitBreakerPolicy;
    use std::borrow::Cow;
    use std::collections::HashMap;
    use std::time::{Duration, Instant};

    /// A normal token, and a half-open probe token from a tripped breaker.
    fn tokens() -> (DispatchToken, DispatchToken) {
        let policy = CircuitBreakerPolicy::new(1, Duration::from_secs(30), Duration::from_secs(5));
        let reg = CircuitBreakerRegistry::new(HashMap::from([("act".to_owned(), policy)]));
        let t0 = Instant::now();
        let DispatchDecision::Allow { token: normal } = reg.on_dispatch("act", t0) else {
            panic!("a closed breaker allows");
        };
        let _ = reg.on_result("act", AttemptOutcome::RetryableFailure, normal, t0);
        let DispatchDecision::Allow { token: probe } =
            reg.on_dispatch("act", t0 + Duration::from_secs(6))
        else {
            panic!("the cooldown admits a probe");
        };
        (normal, probe)
    }

    #[test]
    fn only_a_real_non_probe_call_takes_a_slot() {
        let (normal, probe) = tokens();
        assert!(adaptive_limit_gates(Some(normal)));
        assert!(!adaptive_limit_gates(Some(probe)));
        assert!(!adaptive_limit_gates(None));
    }

    /// Only a retryable failure signals overload. A bad-input failure is
    /// often fast, and its latency would pull the baseline down, so it gives
    /// no sample.
    #[test]
    fn breaker_outcomes_map_to_limit_samples() {
        assert_eq!(
            limit_sample_outcome(Some(AttemptOutcome::Success), None, false),
            Some(SampleOutcome::Answered)
        );
        assert_eq!(
            limit_sample_outcome(Some(AttemptOutcome::NonRetryableFailure), None, false),
            None
        );
        assert_eq!(
            limit_sample_outcome(Some(AttemptOutcome::RetryableFailure), None, false),
            Some(SampleOutcome::Overloaded)
        );
        assert_eq!(limit_sample_outcome(None, None, false), None);
    }

    /// A row read that fails says nothing, so the attempt gives no sample.
    #[test]
    fn a_failed_row_read_is_an_unknown_timeout() {
        use super::timed_out_from_row;
        use crate::error::HarvestError;
        let timeout = "timeout: Heartbeat for charge_card".to_owned();
        assert_eq!(
            timed_out_from_row(Err(HarvestError::Config("down".into())), "charge_card"),
            None
        );
        assert_eq!(
            timed_out_from_row(
                Ok(Some(("FAILED".into(), Some(timeout.clone()), false))),
                "charge_card"
            ),
            Some(true)
        );
        assert_eq!(
            timed_out_from_row(Ok(Some(("RUNNING".into(), None, true))), "charge_card"),
            Some(false)
        );
        assert_eq!(
            timed_out_from_row(
                Ok(Some(("PENDING".into(), Some(timeout), true))),
                "charge_card"
            ),
            Some(false),
            "a claim that is still held did not time out"
        );
        assert_eq!(timed_out_from_row(Ok(None), "charge_card"), Some(false));
    }

    /// A late attempt reads the current deadline. A deadline that a resume
    /// moved past the end of the attempt makes it an answer.
    #[test]
    fn a_moved_deadline_decides_a_late_attempt() {
        use super::timed_out_from_deadline;
        use crate::error::HarvestError;
        use crate::queue::TaskDeadline;
        let moved = jiff::Timestamp::now();
        let row = |error: Option<&str>, claim_held, schedule_to_close_at| {
            Ok(Some(TaskDeadline {
                error: error.map(str::to_owned),
                claim_held,
                schedule_to_close_at,
            }))
        };
        let in_time = |at: Option<_>| at != Some(moved);
        // The moved deadline is past the end of the attempt.
        assert_eq!(
            timed_out_from_deadline(row(None, true, Some(moved)), "charge_card", in_time),
            Some(false)
        );
        // The deadline did not move.
        assert_eq!(
            timed_out_from_deadline(row(None, true, None), "charge_card", in_time),
            Some(true)
        );
        // The scanner timed the attempt out.
        assert_eq!(
            timed_out_from_deadline(
                row(
                    Some("timeout: ScheduleToClose for charge_card"),
                    false,
                    Some(moved)
                ),
                "charge_card",
                in_time
            ),
            Some(true)
        );
        assert_eq!(
            timed_out_from_deadline(
                Err(HarvestError::Config("down".into())),
                "charge_card",
                in_time
            ),
            None
        );
        assert_eq!(
            timed_out_from_deadline(Ok(None), "charge_card", in_time),
            Some(true)
        );
    }

    /// The by-id claim's own exclusion list tells whether saturation caused
    /// a miss. Current limiter state can change after the claim.
    #[test]
    fn a_marked_exclusion_records_the_saturation_cause() {
        use super::excluded_as_saturated;
        let exclusions = vec!["gpu_job".to_owned(), "\u{1}charge_card".to_owned()];
        assert!(excluded_as_saturated(&exclusions, "charge_card"));
        assert!(!excluded_as_saturated(&exclusions, "gpu_job"));
        assert!(!excluded_as_saturated(&exclusions, "send_email"));
    }

    /// The timeout decision table (issue #1836).
    #[test]
    fn the_timeout_decision_follows_the_evidence() {
        use super::{AttemptEnd, TimeoutCheck, timeout_check};
        // A sealed transactional success held its claim, so it never timed
        // out, whatever the clock says.
        assert_eq!(
            timeout_check(true, AttemptEnd::new(true, true), true),
            TimeoutCheck::NotTimedOut
        );
        assert_eq!(
            timeout_check(false, AttemptEnd::new(true, false), false),
            TimeoutCheck::TimedOut
        );
        // A resume can move a schedule-to-close deadline, so a late attempt
        // reads the current one.
        assert_eq!(
            timeout_check(false, AttemptEnd::new(true, true), false),
            TimeoutCheck::RecheckDeadline
        );
        assert_eq!(
            timeout_check(false, AttemptEnd::new(true, true), true),
            TimeoutCheck::RecheckDeadline
        );
        assert_eq!(
            timeout_check(false, AttemptEnd::new(false, true), true),
            TimeoutCheck::ReadRow
        );
        assert_eq!(
            timeout_check(false, AttemptEnd::new(false, true), false),
            TimeoutCheck::NotTimedOut
        );
    }

    /// A cancel can mean a lost claim. A heartbeat timeout can take the
    /// claim before the local clock sees the heartbeat budget spent. The
    /// budget starts at the claim in the database. So a task with a
    /// heartbeat timeout always reads the row.
    #[test]
    fn the_claim_may_be_lost_after_a_cancel_or_with_a_heartbeat_timeout() {
        use super::claim_may_be_lost;
        assert!(claim_may_be_lost(true, false));
        assert!(!claim_may_be_lost(false, false));
        assert!(claim_may_be_lost(false, true));
    }

    /// The deadline check uses the database-clock budget and the monotonic
    /// elapsed time, so a host clock skew cannot change the answer.
    #[test]
    fn the_deadline_check_ignores_the_host_clock() {
        use super::past_attempt_deadline;
        // Database timestamps far from the host clock, as under a skew.
        let started = crate::time::utc_ymd_hms(2001, 1, 1, 0, 0, 0);
        let deadline = started.map(|s| s + jiff::SignedDuration::from_millis(300));
        let ms = Duration::from_millis;
        assert!(!past_attempt_deadline(deadline, started, ms(280)));
        assert!(past_attempt_deadline(deadline, started, ms(300)));
        assert!(past_attempt_deadline(deadline, started, ms(320)));
        assert!(!past_attempt_deadline(None, started, ms(10_000)));
        assert!(!past_attempt_deadline(deadline, None, ms(10_000)));
        // A deadline before the claim leaves no budget.
        assert!(past_attempt_deadline(started, deadline, ms(0)));
    }

    /// The scanner's timeout errors for this activity are timeouts. Other
    /// errors, such as a cancel, and other activities are not.
    #[test]
    fn only_an_attempt_timeout_of_this_activity_matches() {
        use super::is_attempt_timeout_error;
        assert!(is_attempt_timeout_error(
            "timeout: Heartbeat for charge_card",
            "charge_card"
        ));
        assert!(is_attempt_timeout_error(
            "timeout: StartToClose for charge_card",
            "charge_card"
        ));
        assert!(is_attempt_timeout_error(
            "timeout: ScheduleToClose for charge_card",
            "charge_card"
        ));
        assert!(!is_attempt_timeout_error(
            "timeout: ScheduleToStart for charge_card",
            "charge_card"
        ));
        assert!(!is_attempt_timeout_error(
            "timeout: Heartbeat for send_email",
            "charge_card"
        ));
        assert!(!is_attempt_timeout_error("cancelled", "charge_card"));
    }

    /// An attempt cancelled because its deadline passed timed out. A hung
    /// dependency is overload, so it must back the cap off.
    #[test]
    fn a_timed_out_attempt_is_overload() {
        assert_eq!(
            limit_sample_outcome(None, None, true),
            Some(SampleOutcome::Overloaded)
        );
    }

    /// A panic is a fault of the worker, not of the dependency, so it gives
    /// no sample.
    #[test]
    fn a_panic_gives_no_sample() {
        assert_eq!(
            limit_sample_outcome(
                Some(AttemptOutcome::RetryableFailure),
                Some(crate::failure::ERROR_TYPE_HANDLER_PANIC),
                false
            ),
            None
        );
    }

    /// A worker fault that ends past the deadline is still a worker fault.
    /// Its late end says nothing about the dependency, so it gives no sample.
    #[test]
    fn a_late_worker_local_failure_gives_no_sample() {
        assert_eq!(
            limit_sample_outcome(
                Some(AttemptOutcome::RetryableFailure),
                Some(crate::failure::ERROR_TYPE_HANDLER_PANIC),
                true
            ),
            None
        );
    }

    /// A WASM module or runtime failure is a fault of the worker or the
    /// guest, not of the dependency, so it gives no sample.
    #[cfg(feature = "wasm-activities")]
    #[test]
    fn wasm_module_failures_give_no_sample() {
        for error_type in [
            crate::failure::ERROR_TYPE_WASM_MODULE_LOOKUP_FAILED,
            crate::failure::ERROR_TYPE_WASM_MODULE_UNAVAILABLE,
            crate::failure::ERROR_TYPE_WASM_MODULE_INVALID,
            crate::failure::ERROR_TYPE_RESOURCE_EXHAUSTED,
            crate::failure::ERROR_TYPE_WASM_TRAP,
            crate::failure::ERROR_TYPE_SANDBOX_DENIED,
            crate::failure::ERROR_TYPE_WASM_OUTPUT_TOO_LARGE,
            crate::failure::ERROR_TYPE_WASM_JOURNAL_DIVERGENCE,
        ] {
            assert_eq!(
                limit_sample_outcome(
                    Some(AttemptOutcome::RetryableFailure),
                    Some(error_type),
                    false
                ),
                None,
                "{error_type}"
            );
        }
    }

    #[test]
    fn claim_exclusions_borrow_when_no_type_is_saturated() {
        let ineligible = vec!["gpu_job".to_owned()];
        let out = claim_exclusions(&ineligible, &[], Vec::new());
        assert!(matches!(out, Cow::Borrowed(_)));
        assert_eq!(out.as_ref(), ineligible.as_slice());
    }

    /// A saturated type carries the marker, so the claim skips it even on
    /// a row with capability requirements.
    #[test]
    fn claim_exclusions_add_the_saturated_types_with_the_marker() {
        let ineligible = vec!["gpu_job".to_owned()];
        let out = claim_exclusions(&ineligible, &[], vec!["charge_card".to_owned()]);
        assert_eq!(
            out.as_ref(),
            ["gpu_job".to_owned(), "\u{1}charge_card".to_owned()].as_slice()
        );
    }

    /// A type that a cost signal holds is skipped like a saturated one
    /// (autumn#1720). Its name already carries the marker.
    #[test]
    fn claim_exclusions_add_the_cost_held_types() {
        let ineligible = vec!["gpu_job".to_owned()];
        let held = ["\u{1}train_model".to_owned()];
        let out = claim_exclusions(&ineligible, &held, Vec::new());
        assert!(matches!(out, Cow::Owned(_)));
        assert_eq!(
            out.as_ref(),
            ["gpu_job".to_owned(), "\u{1}train_model".to_owned()].as_slice()
        );
        let out = claim_exclusions(&ineligible, &held, vec!["charge_card".to_owned()]);
        assert_eq!(
            out.as_ref(),
            [
                "gpu_job".to_owned(),
                "\u{1}train_model".to_owned(),
                "\u{1}charge_card".to_owned()
            ]
            .as_slice()
        );
    }
}
