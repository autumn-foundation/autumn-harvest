//! Capability misses: the release of a task and the miss evidence.

use super::claim_lock::TaskClaim;
use super::dispatch_hints::record_pending_hints;
use crate::cached_stmt::CachePreparedDsl as _;
use crate::error::HarvestResult;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use std::time::Duration as StdDuration;
use uuid::Uuid;

/// SQL for [`release_task_for_capability_miss`], exposed for no-DB shape tests
/// (issue #804).
///
/// The parameters identify the row and the claim. `$1` is the task id, `$2`
/// the releasing worker's id and `$3` the backoff in seconds. `$4` is the
/// claim's `crash_strikes`, `$5` the handler frontier and `$6` the claim's
/// `attempt`.
///
/// The `phase` selects between three literal statements rather than binding
/// flags, mirroring [`park_workflow_task_query`]. It takes the phase itself,
/// not the two booleans it implies. That keeps
/// [`crate::error::CapabilityMissPhase`] the single source of truth. It also
/// makes the one incoherent combination unrepresentable: clear the crash
/// strikes *and* restore the attempt. The two clauses it governs:
///
/// - **`crash_strikes = 0`** only when the miss was detected *after* the
///   workflow body ran to a conclusion
///   ([`crate::error::CapabilityMissPhase::clears_crash_strikes`]). The
///   counter of issue #367 counts the worker processes a task has killed. A
///   pre-/mid-handler miss ran nothing and is not evidence about it. Suppose
///   an incapable claim lands between two capable crashes. An unconditional
///   zero resets the streak every time, so a heterogeneous fleet never reaches
///   `poison_pill_threshold`. No variant ever
///   *increments* it, which is what AC4 actually requires.
/// - **`attempt = GREATEST(attempt - 1, 0)`** only when the handler was never
///   reached ([`crate::error::CapabilityMissPhase::restores_dispatch_attempt`]).
///   `attempt` is both the retry budget and the "first dispatch?" signal that
///   `record_workflow_started` reads. Once the handler has begun, the start
///   metric has already fired. See that predicate for the full argument.
///
/// One statement, guarded on the claim: `state = 'RUNNING' AND worker_id = $2
/// AND crash_strikes = $4 AND attempt = $6`. It can only undo *this* claim. A
/// concurrent reclaim that already took the row matches 0 rows here. The
/// `attempt` term is checked against the row before the `SET`, so the arm that
/// lowers `attempt` still matches its own claim (issue #1917).
///
/// Two details that are load-bearing rather than incidental:
///
/// - **The backoff is computed from the DB clock** (`NOW() + make_interval`),
///   not the host clock. `claim_task` compares `scheduled_at` against Postgres
///   `NOW()`. This module already tolerates up to
///   [`IMMEDIATE_SCHEDULE_SKEW_SECS`] of host/DB skew. That skew would swallow
///   the first three backoffs whole. For an ordinary retry, an early fire is
///   harmless. Here the backoff alone spaces redeliveries out across a rolling
///   deploy, so clock skew must not defeat it.
/// - **`error` is left entirely untouched.** A capability miss is not a task
///   failure, because the handler never ran. So the column for real failure
///   reporting must not carry an infrastructure diagnostic. Two surfaces read
///   it and would both be misled. One is `ActivityContext::previous_failure()`,
///   which an author branches on. The sharper one is the issue #773 `/stack`
///   endpoint. It renders any non-null `error` on a pending activity as a
///   `last_failure`. The release also restores `attempt` to `0`. An
///   activity-task miss is always [`crate::error::CapabilityMissPhase::BeforeHandler`],
///   so the phase gate never withholds the restoration here. So `/stack` would
///   report a failure at an otherwise-unreachable `attempt: 0` for an
///   activity that never executed. That violates #773 AC3 ("a never-failed
///   pending activity omits `last_failure`"). It also makes a blameless deploy
///   skew look like an application bug. That surface's runbook question is
///   "why is this activity retrying?". The diagnostic still
///   reaches the operator through the release's `tracing::info!` and the
///   `harvest.task.capability_miss` counter.
#[must_use]
pub const fn release_task_for_capability_miss_query(
    phase: crate::error::CapabilityMissPhase,
) -> &'static str {
    // Both clauses derive from `phase`, so the arms below cover exactly the
    // three reachable combinations. Only `AfterHandler` clears the crash
    // strikes. Only `BeforeHandler` restores the attempt. So "clear AND
    // restore" cannot be constructed.
    if phase.clears_crash_strikes() {
        // AfterHandler: the body reached a conclusion on this worker, so the
        // #367 crash streak is genuinely broken. The start metric has already
        // fired, so `attempt` stays put.
        concat!(
            "UPDATE harvest_task_queue \
         SET state = 'PENDING', \
             worker_id = NULL, \
             started_at = NULL, \
             last_heartbeat_at = NULL, \
             crash_strikes = 0, \
             capability_misses = CASE \
                 WHEN capability_miss_handler IS DISTINCT FROM $5 THEN 1 \
                 ELSE LEAST(capability_misses, 2147483646) + 1 \
             END, \
             capability_miss_workers = CASE \
                 WHEN capability_miss_handler IS DISTINCT FROM $5 THEN ARRAY[$2] \
                 WHEN $2 = ANY(capability_miss_workers) THEN capability_miss_workers \
                 ELSE array_append(capability_miss_workers, $2) \
             END, \
             capability_miss_handler = $5, \
             scheduled_at = NOW() + make_interval(secs => $3), \
             sticky_worker_id = NULL, \
             sticky_until = NULL, \
             sticky_timeout = NULL, \
             wake_requested = FALSE, \
             activity_name = CASE WHEN task_type = 'workflow' THEN NULL ELSE activity_name END \
         WHERE id = $1 AND ",
            crate::row_guard::row_guard_sql!(
                "state = 'RUNNING' AND worker_id = $2 AND crash_strikes = $4 AND attempt = $6"
            ),
            " RETURNING COALESCE(array_length(capability_miss_workers, 1), 0) \
             AS distinct_miss_workers"
        )
    } else if phase.restores_dispatch_attempt() {
        // BeforeHandler: nothing ran at all. Restore the claim-time increment
        // so the miss neither drains an activity's retry budget nor blocks a
        // workflow's first-dispatch start metric.
        concat!(
            "UPDATE harvest_task_queue \
         SET state = 'PENDING', \
             worker_id = NULL, \
             started_at = NULL, \
             last_heartbeat_at = NULL, \
             attempt = GREATEST(attempt - 1, 0), \
             capability_misses = CASE \
                 WHEN capability_miss_handler IS DISTINCT FROM $5 THEN 1 \
                 ELSE LEAST(capability_misses, 2147483646) + 1 \
             END, \
             capability_miss_workers = CASE \
                 WHEN capability_miss_handler IS DISTINCT FROM $5 THEN ARRAY[$2] \
                 WHEN $2 = ANY(capability_miss_workers) THEN capability_miss_workers \
                 ELSE array_append(capability_miss_workers, $2) \
             END, \
             capability_miss_handler = $5, \
             scheduled_at = NOW() + make_interval(secs => $3), \
             sticky_worker_id = NULL, \
             sticky_until = NULL, \
             sticky_timeout = NULL, \
             wake_requested = FALSE, \
             activity_name = CASE WHEN task_type = 'workflow' THEN NULL ELSE activity_name END \
         WHERE id = $1 AND ",
            crate::row_guard::row_guard_sql!(
                "state = 'RUNNING' AND worker_id = $2 AND crash_strikes = $4 AND attempt = $6"
            ),
            " RETURNING COALESCE(array_length(capability_miss_workers, 1), 0) \
             AS distinct_miss_workers"
        )
    } else {
        // DuringHandler: the body BEGAN (so the start metric fired and
        // `attempt` must stay put) but did not finish (so the #367 streak is
        // not evidence-broken). The one phase where the two clauses disagree.
        concat!(
            "UPDATE harvest_task_queue \
         SET state = 'PENDING', \
             worker_id = NULL, \
             started_at = NULL, \
             last_heartbeat_at = NULL, \
             capability_misses = CASE \
                 WHEN capability_miss_handler IS DISTINCT FROM $5 THEN 1 \
                 ELSE LEAST(capability_misses, 2147483646) + 1 \
             END, \
             capability_miss_workers = CASE \
                 WHEN capability_miss_handler IS DISTINCT FROM $5 THEN ARRAY[$2] \
                 WHEN $2 = ANY(capability_miss_workers) THEN capability_miss_workers \
                 ELSE array_append(capability_miss_workers, $2) \
             END, \
             capability_miss_handler = $5, \
             scheduled_at = NOW() + make_interval(secs => $3), \
             sticky_worker_id = NULL, \
             sticky_until = NULL, \
             sticky_timeout = NULL, \
             wake_requested = FALSE, \
             activity_name = CASE WHEN task_type = 'workflow' THEN NULL ELSE activity_name END \
         WHERE id = $1 AND ",
            crate::row_guard::row_guard_sql!(
                "state = 'RUNNING' AND worker_id = $2 AND crash_strikes = $4 AND attempt = $6"
            ),
            " RETURNING COALESCE(array_length(capability_miss_workers, 1), 0) \
             AS distinct_miss_workers"
        )
    }
}

/// Release a claimed task to `PENDING` when this worker has **no handler** for it.
///
/// A capable peer can then claim it (issue #804). This is the always-on
/// capability floor under build-id routing (#171). SKIP LOCKED has no
/// capability filter, so any worker that polls a queue can claim any task on
/// it. A terminal failure because the *wrong* worker picked the run up loses
/// executions. A routine rolling deploy or a heterogeneous worker pool would
/// trigger it. A release costs the task one backoff interval.
///
/// Semantics, and why each differs from a plain reschedule:
///
/// - **`attempt` is restored only when the handler was never reached**
///   (`GREATEST(attempt - 1, 0)`, gated by
///   [`crate::error::CapabilityMissPhase::restores_dispatch_attempt`]).
///   [`claim_task`] increments it on claim. A pre-handler miss ran nothing, so
///   it must not drain the retry budget. Issue #369 fixed that exact bug for
///   rate-limit deferrals. Once the handler has *begun*, `record_workflow_started`
///   has already fired for this execution. Restoring `attempt` would then make
///   the next capable claim look like a first dispatch. That claim would emit
///   the counter a second time. Every activity-task miss is pre-handler, so the
///   budget is still always restored where it is a budget.
/// - **`crash_strikes` is never incremented, and is reset only when the handler
///   ran** (`clear_crash_strikes`). The poison-pill threshold (#367) measures
///   *consecutive* crashes. Only a dispatch that saw the body reach a
///   conclusion without dying proves the streak is broken. A pre-/mid-handler
///   miss ran nothing and leaves the column alone. Zeroing it would let an
///   incapable claim between two capable crashes launder the history of the
///   task forever. Either way, the release takes the row out of `RUNNING` with
///   `worker_id NULL`. The orphan reclaimer is the only writer that
///   *increments* the column, and it cannot see the row at all.
/// - **`capability_misses` is incremented** — the only counter a capability
///   miss advances. It bounds the bounce; the caller escalates at
///   `WorkerConfig::capability_miss_max_redeliveries`.
/// - **Sticky affinity is cleared** — the pinned worker is the one that just
///   proved it cannot run this task. Leaving the pin would make the release a
///   no-op (only that worker could re-claim it) and burn the redelivery budget
///   on a single incapable worker.
/// - **`activity_name` is cleared on workflow rows only** — a stale
///   `mixed_signal_suspension` sentinel would let an unrelated wake reset
///   `scheduled_at` and bypass the backoff (issue #603). On an activity row
///   `activity_name` is load-bearing and is preserved.
///
/// No `pg_notify`: the row is deliberately not claimable until `scheduled_at`,
/// so waking pollers early would be pure noise (mirrors
/// [`requeue_workflow_task_nd_blocked`]).
///
/// `phase` is the [`crate::error::CapabilityMissPhase`] of the miss. It
/// governs both conditional clauses. [`release_task_for_capability_miss_query`]
/// says why a pre-/mid-handler miss must leave the counter of issue #367 alone.
/// It also says why a post-handler miss must leave `attempt` alone.
///
/// Returns `Some(distinct_miss_workers)` when the claim of this worker was
/// released. It carries the **post-update** cardinality of
/// `capability_miss_workers` as this statement committed it. `None` means
/// something else already took the row, such as an orphan reclaim that won the
/// race. The caller must then treat the task as no longer its own.
///
/// The `UPDATE` returns the count, because the earlier read of the caller can
/// disagree with it. `observe_miss_and_fleet` snapshots the array before the
/// release. A peer that restarts onto a capable build then runs
/// [`invalidate_capability_miss_evidence_for_worker`]. That `array_remove`s
/// its own id from exactly these `RUNNING` rows. This statement appends the
/// claimant to the *post-invalidation* array. So a snapshot-derived number
/// over-reports: `{A,B}` + claimant `C` reads as 3, while the row holds
/// `{B,C}`. The count of what the write produced makes the rollout diagnostic
/// true by construction, not by a timing assumption.
///
/// `claim_crash_strikes` is the `crash_strikes` value the dispatcher observed
/// when it claimed the row. It makes this release apply to **that** claim, not
/// merely to that *worker*.
/// [`crate::poison_pill::requeue_orphan`] hands an orphaned row back as
/// `PENDING` / `worker_id = NULL` with `crash_strikes + 1`. Nothing stops the
/// same worker from winning it again. So a `(state, worker_id)` guard also
/// matches that *new* claim. A release would then re-`PENDING` a row whose
/// replacement handler is already running. That invites a second concurrent
/// claim of the same task. It also rolls back an `attempt` of the new
/// dispatch. `crash_strikes` is the right discriminator, because the requeue
/// that creates the race bumps it. The terminal escalation guard
/// ([`claim_still_held_for_update`]) already keys on it.
///
/// `claim.attempt` is the `attempt` value of that claim. It closes the other
/// path to the same race (issue #1917). The stuck-running requeue
/// (`poison_pill::requeue_stuck_task`) keeps `crash_strikes`, and the same
/// worker can win the row again. A workflow cycle reaches this release after
/// its handler starts, so a stale cycle can still run. Only `attempt` tells its
/// claim apart from the later one. `formal/tla/WorkflowTaskClaim.tla` models
/// this race.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on update failure.
pub async fn release_task_for_capability_miss(
    conn: &mut AsyncPgConnection,
    claim: &TaskClaim,
    backoff: StdDuration,
    phase: crate::error::CapabilityMissPhase,
    claim_crash_strikes: i32,
    frontier: &str,
) -> HarvestResult<Option<i32>> {
    // Bounded by `capability_miss_backoff`'s 30s cap; the clamp is defensive.
    let backoff_secs = f64::min(backoff.as_secs_f64(), 3600.0);
    let released = diesel::sql_query(release_task_for_capability_miss_query(phase))
        .bind::<diesel::sql_types::Uuid, _>(claim.task_id)
        .bind::<diesel::sql_types::Text, _>(&claim.worker_id)
        .bind::<diesel::sql_types::Double, _>(backoff_secs)
        .bind::<diesel::sql_types::Integer, _>(claim_crash_strikes)
        .bind::<diesel::sql_types::Text, _>(frontier)
        .bind::<diesel::sql_types::Integer, _>(claim.attempt)
        .get_results::<DistinctMissWorkersRow>(conn)
        .await
        .map_err(crate::error::database_error)?;
    // Dispatch hint (issue #1312). The release statement returns the miss
    // cardinality rather than the hint columns, so the hint is read by id.
    if !released.is_empty() {
        record_pending_hints(conn, &[claim.task_id]).await;
    }
    Ok(released
        .into_iter()
        .next()
        .map(|row| row.distinct_miss_workers))
}

/// The post-update `capability_miss_workers` cardinality returned by
/// [`release_task_for_capability_miss_query`].
#[derive(diesel::QueryableByName)]
struct DistinctMissWorkersRow {
    #[diesel(sql_type = diesel::sql_types::Integer)]
    distinct_miss_workers: i32,
}

/// SQL for [`reset_capability_misses_after_inline_progress`]. Extracted as a
/// `const fn` so its shape is unit-testable without a database.
///
/// Guarded on the claim (`state = 'RUNNING' AND worker_id = $2`) so a row a
/// concurrent poison-pill reclaim or operator action already took out from
/// under this dispatch is never rewritten.
#[must_use]
pub const fn reset_capability_misses_after_inline_progress_query() -> &'static str {
    concat!(
        "UPDATE harvest_task_queue \
         SET capability_misses = 0, \
             capability_miss_workers = '{}' \
         WHERE id = $1 AND ",
        crate::row_guard::row_guard_sql!("state = 'RUNNING' AND worker_id = $2")
    )
}

/// Start the capability-miss budget clean because this dispatch made durable
/// inline progress (issue #804).
///
/// `capability_misses` / `capability_miss_workers` describe **one frontier**.
/// That is the position where the workflow is stuck now. So it names the single
/// handler a claiming worker must register to move it. The park-time reset
/// ([`park_workflow_task_sticky_query`]) already encodes that. A park proves a
/// capable worker handled the row, so the next deploy starts with a full budget.
///
/// A workflow task can advance through several local-activity frontiers in ONE
/// dispatch, though. `process_workflow_task` runs them inline in a loop. It
/// parks only on a *non*-local suspension. Each completion is appended
/// durably, so the frontier moves permanently. But nothing parked, so the
/// counters still describe the frontier that is now passed. Suppose worker A
/// misses local activity X, and worker B later misses local activity Y. That
/// reads as "two distinct workers missed this task". The registry confirms
/// both are live, and the run fails terminally, even though A may register Y.
/// That conclusion is the exact opposite of the truth. Issue #804 exists to
/// prevent this failure mode.
///
/// This reset cannot release forever. A *completed* local activity resolves
/// from history on the next replay (`HistoryMatch::Matched`) and emits no
/// command. So a given frontier can make inline progress at most once. A
/// workflow has a bounded number of local-activity call sites, and the history
/// hard cap bounds that too. The budget thus becomes "per frontier", not "per
/// task", which is what it always meant.
///
/// This reset covers the frontier moves a *dispatch* makes. A third mover needs
/// no reset at all: newly INGESTED history. A due timer fire, a pending signal,
/// or an external delta that `prepare_workflow_task_with_cache` appends before
/// the capability gate can move the frontier. No park and no inline progress
/// come between. The evidence key on the missed handler
/// (`capability_miss_handler`) handles that one, not a reset. The counters
/// simply do not apply to a handler they were not recorded against. So a stale
/// key needs no cleanup. It also makes THIS reset belt-and-braces for the
/// inline case. A row left keyed to a retired frontier reads as a fresh budget
/// either way. The reset keeps its own job: it clears the absolute-ceiling
/// count, which the key alone does not touch.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on update failure.
pub async fn reset_capability_misses_after_inline_progress(
    conn: &mut AsyncPgConnection,
    task_id: Uuid,
    worker_id: &str,
) -> HarvestResult<bool> {
    let updated = diesel::sql_query(reset_capability_misses_after_inline_progress_query())
        .bind::<diesel::sql_types::Uuid, _>(task_id)
        .bind::<diesel::sql_types::Text, _>(worker_id)
        .cache_prepared()
        .execute(conn)
        .await
        .map_err(crate::error::database_error)?;
    Ok(updated > 0)
}

/// SQL for [`invalidate_capability_miss_evidence_for_worker`]. Extracted as a
/// `const fn` so its shape is unit-testable without a database.
///
/// Deliberately touches **only** `capability_miss_workers`. `capability_misses`
/// is a true historical count of the releases of this frontier. It backs the
/// ungated absolute ceiling (`CAPABILITY_MISS_TOTAL_BUDGET_MULTIPLIER`). That
/// ceiling bounds the release loop even with no fleet evidence available. A
/// decrement here would remove that bound. The removal of one stale ID only
/// weakens the *fleet* evidence. That biases toward a release, not a terminal
/// failure.
/// **Actionable rows only.** `complete_task` does not clear
/// `capability_miss_workers`, so a queue with real history accumulates terminal
/// rows still naming past missers. Rewriting those is pure cost: a terminal task
/// is never redelivered and never escalated, so its array cannot influence any
/// decision. Worse, the cost is on the *startup* path. This runs in the same
/// transaction as `register_worker`, so the worker is not published to the
/// fleet until it finishes. The `queue_name` indexes are partial to pending
/// rows. The `state` filter bounds the scan to the rows the evidence can
/// actually affect.
///
/// # The empty-array guard is load-bearing
///
/// `capability_miss_workers <> '{}'` reads as redundant next to the membership
/// test, but it is not. `idx_harvest_tq_capability_miss_workers` is partial on
/// this predicate. The Postgres implication prover cannot derive it from
/// `$1 = ANY(...)`. Drop the conjunct
/// and the index stops matching. This statement then silently returns to the
/// full backlog scan it exists to avoid. On a 200k-row backlog that measured
/// `Index Scan` / 9 buffers / 1.7 ms versus `Seq Scan` / 3848 buffers / 83 ms.
/// Pinned by
/// `dropping_the_empty_array_guard_returns_the_invalidation_to_a_full_scan`.
///
/// On its own, it is correctness-neutral. A row with no recorded miss cannot
/// name `$1`, so the guard never changes which rows are updated.
#[must_use]
pub const fn invalidate_capability_miss_evidence_for_worker_query() -> &'static str {
    "UPDATE harvest_task_queue \
     SET capability_miss_workers = array_remove(capability_miss_workers, $1) \
     WHERE queue_name = ANY($2) \
       AND state IN ('PENDING', 'RUNNING') \
       AND capability_miss_workers <> '{}' \
       AND $1 = ANY(capability_miss_workers)"
}

/// Drop a worker ID's stale capability-miss evidence because that ID has just
/// (re-)registered (issue #804).
///
/// `capability_miss_workers` stores **bare worker IDs**.
/// [`crate::workers::register_worker`] upserts on `worker_id` and refreshes
/// `started_at` and `build_id`. A worker can restart with the *same*
/// configured `worker_id` but a *new* build that has the missing handler. By
/// ID alone, it is indistinguishable from the old incapable instance.
///
/// The harm is a false terminal failure at exactly the wrong moment. Once the
/// persisted release budget is spent, another incapable claimant reads the
/// live fleet. It sees the ID of the restarted worker already covered by the
/// stale evidence. It derives
/// [`crate::worker::FleetCapabilityEvidence::AllLiveWorkersMissed`] and
/// escalates. The execution fails terminally just as the capable build
/// arrives. Issue #804 exists to prevent precisely that outcome.
///
/// Clearing the evidence of the ID on re-registration restores the truth. Nobody
/// has seen the restarted instance miss this frontier. So the fleet is no
/// longer "all missed", and the task is released for it to claim.
///
/// # Trade-off
///
/// A worker crash-looping on the same *incapable* build also clears its own
/// evidence on each restart, so the `AllLiveWorkersMissed` total bound stops
/// applying to it. The ungated absolute ceiling on `capability_misses` still
/// bounds that case, and this function never decrements it. The degradation is
/// deliberately in the safe direction. It prefers to hold a task rather than
/// fail an execution that a deploy could still rescue (AC1).
///
/// Scoped by `queue_name` so a worker only invalidates evidence on queues it
/// actually polls.
///
/// # Deliberately not ownership-guarded
///
/// Unlike every other writer of these columns, this statement has no
/// `state = 'RUNNING' AND worker_id = $n` clause. It must reach a row that
/// **another worker is processing now**. The stale evidence would poison
/// exactly the decision on that row. Otherwise a worker with a claim from
/// before this restart still weighs the old instance as incapable. It then
/// fails the run terminally (issue #804).
///
/// So this is the one writer that can change the columns between a claim and
/// its miss. That is why the decision path re-reads them through
/// [`read_capability_miss_state`], not the claim-time snapshot. The re-read is
/// safe in one direction by construction. This statement only *removes*
/// entries. So a fresher read can only weaken the fleet evidence, and only
/// bias toward a release.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on update failure.
pub async fn invalidate_capability_miss_evidence_for_worker(
    conn: &mut AsyncPgConnection,
    worker_id: &str,
    queues: &[String],
) -> HarvestResult<usize> {
    if queues.is_empty() {
        return Ok(0);
    }
    let cleared = diesel::sql_query(invalidate_capability_miss_evidence_for_worker_query())
        .bind::<diesel::sql_types::Text, _>(worker_id)
        .bind::<diesel::sql_types::Array<diesel::sql_types::Text>, _>(queues)
        .execute(conn)
        .await
        .map_err(crate::error::database_error)?;
    Ok(cleared)
}

/// SQL for [`read_capability_miss_state`]. Extracted as a `const fn` so its
/// shape is unit-testable without a database.
///
/// Ownership-guarded (`state = 'RUNNING' AND worker_id = $2`) for the same
/// reason as the release statement. A concurrent poison-pill reclaim or an
/// operator action can take the row from this dispatch. This dispatch then
/// has no say about that row. If the statement returned its counters, this
/// worker could escalate a claim it no longer holds.
#[must_use]
pub const fn read_capability_miss_state_query() -> &'static str {
    // `$3` is the frontier this dispatch is missing (`{kind}:{name}`, from
    // `MissingHandler::frontier_key`). It can differ from the one the row
    // records. The stored counters are then evidence about an earlier frontier.
    // No peer has ever been offered the current frontier. Charging their spend
    // to it terminally fails a run that the fleet can still finish (issue
    // #804). Zeroing here and not in the caller keeps the comparison ATOMIC
    // with the read. The row cannot change frontier between deciding which
    // counters apply and reading them.
    //
    // `IS DISTINCT FROM` (not `<>`) so a `NULL` handler — no frontier recorded
    // yet — reads as a mismatch and therefore as a full budget.
    concat!(
        "SELECT \
             CASE WHEN capability_miss_handler IS DISTINCT FROM $3 \
                 THEN 0 ELSE capability_misses END AS capability_misses, \
             CASE WHEN capability_miss_handler IS DISTINCT FROM $3 \
                 THEN '{}'::text[] ELSE capability_miss_workers END AS capability_miss_workers \
         FROM harvest_task_queue \
         WHERE id = $1 AND ",
        crate::row_guard::row_guard_sql!("state = 'RUNNING' AND worker_id = $2")
    )
}

/// The task's capability-miss counters **as they stand now**, for the
/// release-vs-escalate decision (issue #804).
///
/// Returns `None` when `worker_id` no longer holds the row, because a
/// concurrent reclaim or operator action took it. The caller then decides on
/// the state it last saw. That is safe, because the release that follows is
/// itself ownership-guarded and does nothing.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] if the query fails.
pub async fn read_capability_miss_state(
    conn: &mut AsyncPgConnection,
    task_id: Uuid,
    worker_id: &str,
    frontier: &str,
) -> HarvestResult<Option<(i32, Vec<String>)>> {
    #[derive(diesel::QueryableByName)]
    struct MissStateRow {
        #[diesel(sql_type = diesel::sql_types::Integer)]
        capability_misses: i32,
        #[diesel(sql_type = diesel::sql_types::Array<diesel::sql_types::Text>)]
        capability_miss_workers: Vec<String>,
    }

    let rows: Vec<MissStateRow> = diesel::sql_query(read_capability_miss_state_query())
        .bind::<diesel::sql_types::Uuid, _>(task_id)
        .bind::<diesel::sql_types::Text, _>(worker_id)
        .bind::<diesel::sql_types::Text, _>(frontier)
        .load(conn)
        .await
        .map_err(crate::error::database_error)?;
    Ok(rows
        .into_iter()
        .next()
        .map(|r| (r.capability_misses, r.capability_miss_workers)))
}
