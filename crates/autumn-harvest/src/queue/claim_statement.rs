//! One claim statement in its own transaction.

use super::claim::ClaimFairness;
use super::claim::ClaimSlots;
use super::claim::SlottedClaim;
use super::claim::take_claim_slot;
use super::claim_form::ClaimFormStep;
use super::claim_form::claim_form_step;
use super::claim_sql::CLAIM_AGEING_BEGIN_WITH_SETTINGS_SQL;
use super::claim_sql::CLAIM_BEGIN_WITH_SETTINGS_SQL;
use super::claim_variants::claim_query_for;
use super::claim_variants::lean_claim_query_for;
use super::claim_variants::window_claim_query_for;
use super::claim_window;
use super::claim_window::LeanSkips;
use super::dispatch_hints::record_pending_hints;
use super::dr_fence::CachedClaimQuery;
use super::dr_fence::fence_binding;
use super::fairness::recheck_and_charge;
use super::owned_claim::owned_claim_query_for;
use super::recheck::ClaimOutcome;
use super::task_type::TaskType;
use crate::decision_owner::OwnedClaim;
use crate::error::HarvestResult;
use crate::models::TaskQueueItem;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;

/// One claim statement over `queues`, then the rechecks and the charge.
#[allow(clippy::too_many_lines, clippy::too_many_arguments)]
pub(super) async fn claim_task_one_statement(
    conn: &mut AsyncPgConnection,
    queues: &[String],
    worker_id: &str,
    worker_build_id: &str,
    priority_aging_secs: Option<u32>,
    circuit_breaker_activities: &[String],
    ineligible_activities: &[String],
    shard: Option<crate::types::ShardId>,
    kind: Option<TaskType>,
    fairness: ClaimFairness,
    owned: Option<&OwnedClaim>,
    slots: Option<ClaimSlots>,
    lean: Option<&mut LeanSkips>,
) -> HarvestResult<SlottedClaim> {
    // Two-phase claim using a CTE to avoid holding advisory locks during
    // broad WHERE filtering.
    //
    // Phase 1 (CTE): select the best PENDING candidate using the cap check
    // alone (no advisory lock). FOR UPDATE SKIP LOCKED prevents two workers
    // from picking the same row.
    //
    // Phase 2 (UPDATE): for capped keys, acquire pg_try_advisory_xact_lock
    // only for the single selected candidate and re-verify the cap. The
    // re-check reads the snapshot of the claim statement, which predates the
    // lock. `release_claim_if_over_cap` counts again after the claim, in a
    // fresh snapshot, to close that gap. The advisory lock can fail because
    // another worker holds it. The re-check can find the cap saturated. Then
    // the UPDATE matches 0 rows, and the transaction commits with no change.
    // The PENDING row is free for the next poll at once.
    //
    // The lock is taken only for the final candidate, not during broad
    // filtering. So a worker never holds locks for keys it does not claim,
    // which keeps throughput high under contention.
    //
    // The partial index harvest_task_queue_concurrency_key_running makes the
    // scalar subquery fast: it only scans RUNNING rows with a non-NULL key.
    //
    // Build routing filter (issue #171): a task with required_build_id can only
    // be claimed by a worker whose build_id matches or is declared compatible.
    // An empty build_id matches nothing, so pinning fails closed (issue #1805).
    // When priority_aging_secs is Some(K), each task's effective priority is
    // boosted by floor(wait_seconds / K) to prevent indefinite starvation.
    // A NULL value (or 0, which the builder normalizes to None) disables aging.
    //
    // Circuit-breaker rate limiting (issue #369): `$5` is the static set of
    // activity names with a circuit-breaker policy. For these activities the
    // claim skips BOTH the rate-limit *gate* and the token *debit*. Dispatch
    // enforces the rate limit authoritatively instead. It gates on the real
    // `on_dispatch` decision in process_activity_task. A genuine downstream
    // call atomically consumes a token (`try_consume_rate_limit_token`). It
    // reschedules when no token is available. A `CircuitOpen` short-circuit
    // consumes nothing.
    //
    // This avoids the claim-vs-dispatch staleness race. The breaker state is
    // in-process and can change between claim and dispatch. So a claim-time
    // rate-limit decision keyed on breaker phase is always approximate. At
    // dispatch, short-circuits stay claimable at full speed during an outage
    // (no gate). A real call still never runs without a token (authoritative
    // debit). Non-circuit rate-limited activities gate and debit at claim, as
    // before.
    //
    // The concurrency cap is never bypassed: a real call must always respect
    // `max_concurrent`.
    //
    // Known limitation: a safe-side rate-limit token leak under concurrency
    // contention. It is pre-existing, and the static-rate path shares it
    // (issue #699 review, #9). The `rate_limit_debit` CTE debits a token
    // whenever the bucket of the candidate has one. The `claimed` UPDATE can
    // still match 0 rows. That happens when a `concurrency_key` advisory-lock
    // race is lost, or the re-checked cap is now saturated. The token is then
    // spent, but the task is NOT claimed.
    //
    // This is SAFE-SIDE, because it over-throttles. The invariant "a real call
    // always holds a token" always holds. The leak only *reduces* dispatch
    // below budget and never allows a claim without a token. It is bounded: at
    // most one token per lost claim attempt. It is self-healing: the bucket
    // refills at `refill_rate`, so one refill interval recovers a leaked token.
    // A fix must move the debit inside the success condition of the `claimed`
    // UPDATE. That changes this hot-path CTE for a harmless-direction edge, so
    // it stays as-is on purpose. A scoped follow-up may revisit it. The same
    // applies to a task with both a per-key concurrency cap and any rate limit
    // (static #332 or dynamic per-key #699).
    //
    // Pause gating (issue #383): workflow tasks whose execution is in the
    // `PAUSED` state are never claimed. They stay PENDING (or parked) until the
    // execution is resumed, at which point they become claimable again. This is
    // the single executor-layer chokepoint that defers timer fires, signal
    // deliveries, and activity-completion wakes uniformly while paused — no
    // workflow-author cooperation required. In-flight activity tasks are not
    // `task_type = 'workflow'` and so continue to run to completion.
    //
    // Worker-session hard pin (issue #606): only its `sticky_worker_id` can
    // claim a row with a non-NULL `session_id`. Unlike the ordinary sticky
    // gate above, this condition ignores `sticky_until`. So a session member
    // activity never fails over to another worker, even after the purely
    // bookkeeping sticky lease expires. The local state of the session, such
    // as a downloaded file or GPU memory, exists only on the host worker. A
    // failover would silently produce wrong results, not a safe-but-slow
    // retry.
    let aging_secs_i64: Option<i64> = priority_aging_secs.map(i64::from);

    // The claim and the authoritative queue-pause re-check run in ONE
    // explicitly-`READ COMMITTED` transaction (issue #619).
    //
    // # Why one transaction
    //
    // As two autocommit statements, the claim commits on its own. The re-check
    // can then fail on a transient connection error, a statement cancellation
    // or a pool timeout. The `?` then propagates while the task is already
    // `RUNNING`, with its `attempt` consumed and **no** worker holding it.
    // Recovery is worse than it first looks. The poison-pill reclaimer (issue
    // #367) only reclaims `RUNNING` rows whose `worker_id` has no live
    // `harvest_workers` heartbeat. This worker is alive and still
    // heartbeating, so it never qualifies. An activity configured with neither
    // `start_to_close` nor `heartbeat_timeout` would therefore stay stranded
    // for as long as the worker lives. Inside a transaction, a re-check error
    // rolls the claim back: the row returns to `PENDING` with its `attempt`
    // intact and the next poll re-claims it.
    //
    // # Why the isolation level is pinned rather than inherited
    //
    // The pause contract is *a pause committed before the re-check begins
    // always wins*. It depends entirely on a **fresh** snapshot for the
    // re-check. Under `READ COMMITTED` each statement takes its own snapshot.
    // So the contract holds inside a transaction exactly as it did across two
    // autocommit statements. Under `REPEATABLE READ` it does **not**. Both
    // statements would share the transaction's single snapshot. The re-check
    // could then never observe a pause committed after the claim began. A
    // claim would then silently run on a paused queue, which is the very bug
    // this re-check exists to close.
    //
    // Two autocommit statements were immune to that by construction. Each is
    // its own single-statement transaction, with a snapshot at statement start
    // whatever the isolation level. A wrap without a pin would let an operator
    // disable the guarantee from outside the code. A
    // `default_transaction_isolation = repeatable read` on the database or the
    // role would do it. `build_transaction().read_committed()` emits the level
    // on the `BEGIN` itself, so the guarantee travels with the query.
    //
    // # Cost
    //
    // The `FOR UPDATE SKIP LOCKED` row locks and the rate-limit bucket lock of
    // the claim now last one extra indexed primary-key `UPDATE`. That `UPDATE`
    // hits the row this transaction already locked. Competing claimers
    // `SKIP LOCKED` past that row anyway, since it is `RUNNING` either way. So
    // the added contention is the duration of a single PK probe.
    //
    // # Claim slots
    //
    // With `slots`, the transaction first takes one claim slot of the shard.
    // A miss ends the transaction before any claim statement. `None` from
    // the transaction body is that miss. See [`ClaimSlots`].
    // # One batch for `BEGIN` and the plan settings (issue #2651)
    //
    // The planner settings were a batch of their own, one round trip after
    // the `BEGIN`. The batch below sends both. It is what
    // `build_transaction().read_committed().run()` does, with the settings
    // added to its `BEGIN`: the same transaction manager calls, in the same
    // order. The settings now also cover the claim slot statement, a lookup
    // of one row that they suit.
    //
    // One path differs. A statement of the batch can fail after its `BEGIN`
    // ran, for example on a query cancel. The server then holds an aborted
    // transaction, and the transaction manager records none.
    // `begin_claim_transaction` ends that transaction before it returns.
    let ageing = aging_secs_i64.is_some_and(|secs| secs > 0);
    // A fair claim skips the seek window and always runs the full scan, as
    // ageing does (issue #1976). It takes the same plan settings. Its text
    // differs, so it gets its own cached plan.
    let begin = if ageing || fairness == ClaimFairness::Keys {
        CLAIM_AGEING_BEGIN_WITH_SETTINGS_SQL
    } else {
        CLAIM_BEGIN_WITH_SETTINGS_SQL
    };
    begin_claim_transaction(conn, begin).await?;
    let body: HarvestResult<Option<ClaimOutcome>> = async {
        if let Some(slots) = slots
            && take_claim_slot(conn, slots).await?.is_none()
        {
            return Ok(None);
        }
        // Cross-region DR fence (issues #954, #1823). The unfenced
        // form binds no fence values, so a process with no DR marker
        // sends the same statement as before. `CachedClaimQuery` binds
        // without a boxed builder, so neither form pays a heap
        // allocation per bind.
        let fence = fence_binding(shard);
        // An activity-only claim never takes a workflow row, so it
        // keeps the legacy text (issue #2252).
        let owned = owned.filter(|_| kind != Some(TaskType::Activity));
        let sql = match owned {
            Some(_) => owned_claim_query_for(kind, fence.is_some(), fairness),
            None => claim_query_for(kind, fence.is_some(), fairness),
        };
        let query = |sql| CachedClaimQuery {
            sql,
            ageing,
            worker_id,
            queues,
            worker_build_id,
            aging_secs: aging_secs_i64,
            circuit_breaker_activities,
            ineligible_activities,
            fence: fence.clone(),
            by_id: None,
            owned: owned.map(|o| (o.holder.as_str(), o.mask())),
        };
        // Ageing and fair claims have no seek window.
        let windowed = !ageing && fairness == ClaimFairness::Off;
        let task = if windowed {
            let (fenced, owner_form) = (fence.is_some(), owned.is_some());
            // The lean form goes first when the claim loop allows it (issue
            // #2680). The loop holds one skip for each claim kind, and this
            // claim reads the skip of its kind only. A statement error
            // returns here, before the skip changes, and rolls the
            // transaction back.
            let skip = lean.as_deref().map(|skips| skips.of(kind));
            let lean_step = if claim_window::sends_lean_first(windowed, skip) {
                let lean_form = lean_claim_query_for(kind, fenced, owner_form);
                Some(claim_form_step(conn, query(lean_form)).await?)
            } else {
                None
            };
            if let Some(skips) = lean {
                let answer = lean_step.as_ref().map(ClaimFormStep::step);
                skips.record(kind, answer);
            }
            // A lean fallback claimed no row and changed no row. So the
            // window form is a fresh attempt in the same transaction. After
            // a peer commit on a window row, the claim still holds the lock
            // of the row that the lean form skipped. That lock is its own,
            // so the window form can still take the row.
            let step = match lean_step {
                Some(step @ (ClaimFormStep::Claimed(_) | ClaimFormStep::Empty)) => step,
                Some(ClaimFormStep::Fallback) | None => {
                    let window = window_claim_query_for(kind, fenced, owner_form);
                    claim_form_step(conn, query(window)).await?
                }
            };
            match step {
                ClaimFormStep::Claimed(task) => Some(*task),
                ClaimFormStep::Empty => None,
                ClaimFormStep::Fallback => {
                    let result: Vec<TaskQueueItem> = query(sql)
                        .load(conn)
                        .await
                        .map_err(crate::error::database_error)?;
                    result.into_iter().next()
                }
            }
        } else {
            let result: Vec<TaskQueueItem> = query(sql)
                .load(conn)
                .await
                .map_err(crate::error::database_error)?;
            result.into_iter().next()
        };

        let Some(task) = task else {
            return Ok(Some(ClaimOutcome::Empty));
        };

        recheck_and_charge(conn, task, worker_id, fairness)
            .await
            .map(Some)
    }
    .await;
    let outcome = finish_claim_transaction(conn, body).await?;

    let Some(outcome) = outcome else {
        return Ok(SlottedClaim::NoSlot);
    };
    match outcome {
        ClaimOutcome::Claimed(task) => Ok(SlottedClaim::Claimed(task)),
        // A released row is `PENDING` again now that this transaction has
        // committed, and no dispatch reference names it, so hint it (issue
        // #1312). The by-id path below deliberately does not: its caller still
        // holds the reference and releases it with backoff.
        ClaimOutcome::Released(task_id) => {
            record_pending_hints(conn, &[task_id]).await;
            Ok(SlottedClaim::Empty)
        }
        ClaimOutcome::Empty => Ok(SlottedClaim::Empty),
    }
}

/// Open the claim transaction with `begin`, a batch that starts with `BEGIN`.
///
/// # A failure inside the batch
///
/// A statement after the `BEGIN` can fail, for example on a query cancel or
/// a statement timeout. The server session is then in an aborted
/// transaction. The transaction manager sees a failed `BEGIN` and records no
/// transaction, so nothing would roll it back. The pool would hand the
/// connection out again, and each statement on it would fail.
///
/// So a database error here sends one `ROLLBACK`. With no open transaction
/// the server answers with a warning only. If that `ROLLBACK` fails too, the
/// manager is set to its error state, and the pool drops the connection.
///
/// Only a database error takes this path. The other errors of
/// `begin_transaction_sql` come before it sends a statement. One of them is
/// `AlreadyInTransaction`, and a `ROLLBACK` there would end the transaction
/// of the caller.
pub(super) async fn begin_claim_transaction(
    conn: &mut AsyncPgConnection,
    begin: &'static str,
) -> HarvestResult<()> {
    let Err(begin_error) =
        diesel_async::AnsiTransactionManager::begin_transaction_sql(conn, begin).await
    else {
        return Ok(());
    };
    if matches!(begin_error, diesel::result::Error::DatabaseError(..))
        && diesel_async::SimpleAsyncConnection::batch_execute(conn, "ROLLBACK")
            .await
            .is_err()
    {
        use diesel_async::TransactionManager as _;
        diesel_async::AnsiTransactionManager::transaction_manager_status_mut(conn).set_in_error();
    }
    Err(crate::error::database_error(begin_error))
}

/// [`begin_claim_transaction`] for a test that makes the batch fail after
/// its `BEGIN`.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] when the batch fails.
#[doc(hidden)]
pub async fn begin_claim_transaction_for_test(
    conn: &mut AsyncPgConnection,
    begin: &'static str,
) -> HarvestResult<()> {
    begin_claim_transaction(conn, begin).await
}

/// Commit the claim transaction on `Ok`, and roll it back on `Err`.
///
/// It is the end of `TransactionBuilder::run` for a transaction that
/// `begin_transaction_sql` opened (issue #2651). A failed rollback wins over
/// the body error, as it does there. The connection then holds an open
/// transaction, and the caller must not use it again.
pub(super) async fn finish_claim_transaction<T>(
    conn: &mut AsyncPgConnection,
    body: HarvestResult<T>,
) -> HarvestResult<T> {
    use diesel_async::TransactionManager as _;
    match body {
        Ok(value) => {
            diesel_async::AnsiTransactionManager::commit_transaction(conn)
                .await
                .map_err(crate::error::database_error)?;
            Ok(value)
        }
        Err(error) => {
            diesel_async::AnsiTransactionManager::rollback_transaction(conn)
                .await
                .map_err(crate::error::database_error)?;
            Err(error)
        }
    }
}
