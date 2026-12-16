//! The batched claim: one candidate fetch, then one claim per candidate.

use super::dispatch_hints::record_pending_hints;
use super::dr_fence::fence_binding;
use super::dr_fence::splice_dr_fence;
use super::rate_limit::effective_available_tokens_expr;
use super::recheck::ClaimOutcome;
use super::recheck::apply_post_claim_rechecks;
use crate::cached_stmt::CachePreparedDsl as _;
use crate::error::HarvestResult;
use crate::models::TaskQueueItem;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use jiff::Timestamp;
use jiff_diesel::ToDiesel;
use uuid::Uuid;

// ---------------------------------------------------------------------------
// Batched seek-and-refine claim (issue #1340)
// ---------------------------------------------------------------------------

/// A batched, seek-and-refine alternative to [`claim_task_query`]'s
/// single-row form, for the per-key concurrency gate specifically.
///
/// # Scope
///
/// Issue #1177 found that any residual `WHERE` predicate on the claim
/// candidate scan defeats index sort-elision. Each one forces a
/// full-backlog scan per claim. Issue #1340 tracks the architectural fix:
/// fetch a small ordered batch of candidates instead of the single best
/// row. Apply the expensive gate to the batch, and retry with the next
/// batch on exhaustion.
///
/// This module implements that shape for one gate: the per-key concurrency
/// check (issue #247). It is the single most expensive residual predicate
/// measured (`docs/performance.md`: +644% even at low contention). Every
/// other gate in [`claim_task_query`] stays in the batch scan unchanged --
/// pause, sticky, session, build routing, workflow pause, capability
/// labels, rate limiting.
/// `docs/assays/0005-claim-batched-seek-and-refine.md`
/// (ledger #5) prototyped and killed one version of this shape. The kill
/// was a pre-registration fencepost bug, not a mechanism defect: wall-clock
/// cleared every line by 2.9x-190x. Two real correctness bugs surfaced
/// there in review. Both are fixed here from the start:
///
/// 1. The winning candidate must be picked by the SAME per-candidate
///    `pg_try_advisory_xact_lock` + fresh `COUNT` recheck the single-row
///    path already uses. It must never use a batch-wide snapshot taken
///    before any lock. [`claim_batched_candidate_attempt_query`] is that
///    recheck, applied to one already-locked row at a time.
/// 2. The keyset cursor between batches must break ties on `id`, not just
///    on the sort key. `scheduled_at` and priority commonly collide across
///    many rows. A 3-column cursor silently drops tied rows past a batch
///    boundary. The cursor here carries `(sticky_rank, effective_priority,
///    scheduled_at, id)` and compares with an explicit `OR` chain, since
///    the columns sort in mixed directions.
///
/// A third bug surfaced in this session's own review, not ledger #5's.
/// A batch walk debited a rate-limit token for every candidate tried,
/// including one the concurrency gate always rejects. An adversarial
/// batch sharing both a saturated `concurrency_key` and a `rate_limit_key`
/// could leak up to `batch_size * max_batches` tokens from one bucket.
/// That is far more than the single-row path's documented one-token
/// bound. See [`claim_batched_candidate_concurrency_probe_query`] for the
/// fix: a cheap, read-only concurrency check runs first. The debit then
/// only ever runs for a candidate that already cleared the concurrency
/// gate.
///
/// A fourth bug, also caught in this session's review: the batch
/// scan's `schedule_to_close_at > NOW()` filter uses `NOW()`, frozen at
/// transaction start. A deadline that passes in REAL time while an
/// earlier candidate is still being tried would incorrectly still read
/// as live against that frozen snapshot. See
/// [`claim_batched_candidate_attempt_query`]'s own doc for the fix: a
/// fresh `clock_timestamp()` recheck at claim time, the same
/// soft-filter-plus-authoritative-recheck shape the concurrency gate uses.
///
/// A fifth bug, caught by the same reviewer against the fourth bug's own
/// fix. The new `clock_timestamp()` recheck only gated `claimed`, the CTE
/// that performs the update. `rate_limit_debit` is a separate,
/// data-modifying CTE in the same query. Postgres runs it regardless of
/// whether `claimed` uses its result. So an expired-but-rate-limited
/// candidate still spent a token, recreating the third bug's leak on the
/// deadline path instead of the concurrency path. The fix adds the same
/// `$9` deadline check to `rate_limit_debit`'s own `WHERE` clause.
///
/// A sixth bug, caught by the same reviewer against the fifth bug's own
/// fix. `clock_timestamp()` is volatile: unlike `NOW()`, Postgres does
/// not freeze it, so two separate calls in one query can return two
/// different real times. The fifth fix called it once per CTE. A
/// deadline that falls between those two reads could let
/// `rate_limit_debit` commit its token spend while `claimed` rejects the
/// same row in the same statement. The fix adds a leading `now_ts` CTE
/// that calls `clock_timestamp()` once. Both `rate_limit_debit` and
/// `claimed` read that one materialized value, so they always agree on
/// the deadline decision.
///
/// A seventh bug, also caught by the same reviewer. `claimed`'s own
/// `started_at = NOW()` stamps the claim with the transaction-frozen
/// start time, not the real time of the claim. A batch walk can spend
/// real time probing many candidates inside one transaction, so `NOW()`
/// can be stale by the whole walk's duration. `start_to_close` and
/// `heartbeat_timeout` are measured from `started_at`. A stale stamp
/// silently steals part of a task's timeout budget before it starts.
/// The fix reuses `now_ts`: `started_at` reads the same materialized
/// `clock_timestamp()` value the deadline checks already use.
///
/// A ninth bug, caught by the same reviewer against the seventh bug's
/// `now_ts` fix. `now_ts` had no `FROM` clause of its own, so Postgres
/// could resolve it before `rate_limit_debit` even attempted its own row
/// lock. A concurrent transaction holding that lock would then let
/// `now_ts` capture a stale, pre-wait value that `rate_limit_debit`,
/// `claimed`, and `started_at` all reuse. A deadline expiring DURING the
/// wait would incorrectly still read as live. Confirmed against a real
/// Postgres instance, not just reasoned about. The same query shape,
/// run under genuine lock contention, mis-claimed an expired row before
/// the fix and correctly rejected it after. The fix gives `now_ts` its
/// own `FOR UPDATE` lock attempt on the exact bucket row
/// `rate_limit_debit` locks next. So `now_ts` cannot resolve before
/// that wait ends.
///
/// A tenth bug, caught by the same reviewer against the ninth bug's own
/// fix. The forced lock above gated only on `$6::text IS NOT NULL`,
/// missing `rate_limit_debit`'s own `NOT ($7 = ANY($8))` circuit-breaker
/// exclusion. `rate_limit_debit` never touches the bucket row for a
/// circuit-breaker-bypassed activity, so that claim has no reason to
/// wait on it. Without the same exclusion, `now_ts` forced it to wait
/// anyway. That serializes a claim meant to run at full speed behind an
/// unrelated transaction, risking a missed deadline on a lock the claim
/// never needed. The fix adds the same `NOT ($7 = ANY($8))` gate to
/// `now_ts`'s forced lock.
///
/// An eleventh bug (P1), caught by the same reviewer: `rate_limit_debit`
/// wrote `last_refilled_at = NOW()`, the transaction-frozen time, not
/// the real time of the debit. A long batch walk can let another,
/// faster transaction refill the SAME bucket in the meantime. This
/// transaction's own stale `NOW()` can then persist a `last_refilled_at`
/// from BEFORE that other write. A later claimant reading it re-accrues
/// tokens for an interval already accounted for, exceeding the
/// configured rate limit. The fix reuses `now_ts` for every real-time
/// read the rate-limit formula makes, not just `last_refilled_at`. The
/// override-active check, both segments of the piecewise accrual
/// formula, and the final stamp all read the same materialized value.
///
/// A twelfth bug (P2), caught by the same reviewer. A candidate's
/// deadline can expire DURING the batch walk. Not while waiting on its
/// own bucket lock (the ninth bug above), but while an EARLIER
/// candidate's bucket lock is being waited on. That candidate still
/// paid for its own bucket's `now_ts` lock wait before the post-lock
/// deadline check could reject it. That wastes an entire lock wait on a
/// candidate that can never claim, regardless of what the lock
/// protects. [`try_claim_batched_candidate`] now rejects an
/// already-expired candidate against a fresh `Timestamp::now()` before
/// issuing the attempt query at all. It never touches that candidate's
/// bucket lock.
///
/// A thirteenth bug (P2, a real correctness gap, not a performance
/// one), caught by the same reviewer. The batch scan's own build-routing
/// gate (`required_build_id`/`harvest_build_compat`) only filters
/// candidates at SCAN time. The scan and this candidate's own attempt
/// are separate statements. An operator revoking build compatibility
/// in between is invisible to `claimed`'s `WHERE`, which checked only
/// `id = $2` plus the concurrency/rate-limit/deadline gates. A worker
/// could claim a task requiring a build it is no longer compatible
/// with, breaking the replay-determinism guarantee build routing
/// exists to protect. [`claim_task_query`]'s single atomic statement
/// has no such window; this two-phase design does. Fixed by re-running
/// the scan's own build-routing gate, verbatim, in `claimed`'s `WHERE`.
/// A same-review follow-up finding: `rate_limit_debit` is a
/// data-modifying CTE. It runs whether or not `claimed` uses its
/// result, the same shape as the original rate-limit-leak fix. Adding
/// the build-routing gate only to `claimed` left a revoked-build
/// candidate still spending a token. Fixed by adding the same gate,
/// via a small `EXISTS` keyed on `$2`, to `rate_limit_debit`'s own
/// `WHERE`.
///
/// A fourteenth bug (P2), caught by the same reviewer.
/// [`try_claim_batched_candidate`]'s twelfth-bug fix above compared
/// `schedule_to_close_at` against `Timestamp::now()`: the worker HOST's
/// clock, not the database's. If that host clock runs ahead of
/// Postgres, this fast pre-check can reject a candidate the database's
/// own `clock_timestamp()` would still consider live. That is the
/// authoritative source every other deadline check in this module
/// already uses. The reject then delays dispatch until the skewed
/// host clock catches up. Fixed by reading the deadline against a
/// fresh `clock_timestamp()` from the database, not the host. This
/// keeps the fast-reject property (no bucket lock
/// touched) while trusting the same clock as everything else here.
///
/// # What this is not
///
/// This is **not** wired into [`claim_task`] or [`claim_task_on_shard`].
/// Batching locks up to `batch_size` rows per attempt instead of one.
/// `tests/integration/claim_batched_tests.rs` measures real
/// concurrent-claimer correctness under that shape, not merely a stub.
/// Unlike ledger #5's single-session apparatus, this crate's tests drive
/// real concurrent Tokio tasks against a real Postgres. They assert no
/// saturated key is ever over-claimed. What those tests do NOT cover is
/// fleet-scale throughput under contention, only correctness. That gap is
/// what issue #1340 flags before this could become the default claim path.
/// Making this the default claim path needs sign-off from someone with
/// full context on `queue.rs`'s exactly-once-claim and lock-ordering
/// invariants, per issue #1340's own scope.
///
/// This variant applies the cross-region DR fence, like the single-row path
/// (issue #1823). See [`claim_task_batched_candidates_query_fenced`]. It does
/// not implement the by-id claim (issue #1312) that
/// [`claim_task_by_id_query`] adds to the single-row path. A deployment that
/// uses the by-id claim would need it ported here first.
///
/// **Known limitation, safe-side: the advisory lock can be held longer
/// than the single-row path's.** `pg_try_advisory_xact_lock` is
/// transaction-scoped and reentrant. So once one candidate in a batch
/// acquires a saturated key's lock, every later candidate sharing that
/// key re-acquires it instantly. It then holds the lock until this whole
/// claim attempt's transaction ends. That span can cover every candidate
/// in every batch searched. This cannot cause a double-claim. It can only
/// make other workers' claims on that key wait longer. Unmeasured, and
/// not the same gap as the fleet-scale-throughput gap named above.
///
/// **Known limitation, review finding, not fixed here: a rate-limit
/// bucket's row lock is retained the same way, but it can deadlock.**
/// Unlike the advisory lock above, `rate_limit_debit`'s `UPDATE` (and now
/// `now_ts`'s own lookup) takes a real, BLOCKING Postgres row lock on the
/// bucket row. This is present since this module's very first draft, not
/// introduced by the `now_ts` fix. It is held until the whole claim
/// attempt's transaction ends, for every DISTINCT `rate_limit_key` any
/// tried candidate carries, not just the winning one.
///
/// Two claimers walking batches that touch the same two bucket keys in
/// opposite orders can each hold one key while waiting on the other.
/// That is a genuine Postgres deadlock. Postgres detects and resolves
/// it by aborting one claim attempt outright. That surfaces as a clean,
/// typed error a caller's own retry loop already handles, not a wedge
/// or a double-claim. Resolving this needs either a canonical per-transaction
/// lock order across bucket keys or releasing a failed candidate's lock
/// before moving on (a `SAVEPOINT` per candidate). Both are real
/// redesigns, out of scope
/// here. Named explicitly, alongside the gaps above, as what a reviewer
/// needs before this becomes the default claim path.
///
/// Clone-class note: this function's own `required_build_id` and
/// `required_capabilities` checks repeat verbatim in the
/// `claim_candidate_gates_sql!` macro above. See the note on that macro
/// for the token counts and the shared origin commit. It also explains
/// why the two copies cannot fold into
/// [`build_and_capability_eligibility_predicate`] as that function stands
/// today.
// The body is one SQL string literal; the line count is the query's, not
// control flow's -- the same allow `claim_task_query` carries.
#[allow(clippy::too_many_lines)]
#[must_use]
pub fn claim_task_batched_candidates_query() -> &'static str {
    static QUERY: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
        let rate_limit_available = effective_available_tokens_expr("b");
        let due = claim_order_due_sql!();
        let expired_cte = expired_runs_cte_sql!();
        let expired_gate = expired_run_gate_sql!();
        let saturated_gate = saturated_activity_gate_sql!();
        format!(
            "WITH worker_info AS ( \
                 SELECT COALESCE((SELECT labels FROM harvest_workers WHERE worker_id = $1), '{{}}'::jsonb) AS labels \
             ), \
             paused_queues AS MATERIALIZED ( \
                 SELECT COALESCE(array_agg(queue_name), ARRAY[]::text[]) AS names \
                 FROM harvest_queue_pauses \
                 WHERE queue_name = ANY($2) \
             ), \
             paused_activities AS MATERIALIZED ( \
                 SELECT COALESCE(array_agg(activity_name), ARRAY[]::text[]) AS names \
                 FROM harvest_activity_pauses \
             ), \
             {expired_cte} \
             SELECT \
                 id, task_type, concurrency_key, concurrency_cap, rate_limit_key, activity_name, \
                 schedule_to_close_at, {due} AS claim_due_at, \
                 CASE WHEN sticky_worker_id = $1 AND sticky_until > NOW() THEN 1 ELSE 0 END AS sticky_rank, \
                 CASE \
                     WHEN $4::BIGINT IS NOT NULL AND $4::BIGINT > 0 \
                     THEN priority + FLOOR(EXTRACT(EPOCH FROM (NOW() - scheduled_at)) / $4::BIGINT)::INT \
                     ELSE priority \
                 END AS effective_priority \
             FROM harvest_task_queue \
             CROSS JOIN worker_info \
             CROSS JOIN paused_queues \
             CROSS JOIN paused_activities \
             WHERE queue_name = ANY($2) \
               AND state = 'PENDING' \
               AND scheduled_at <= NOW() \
               AND NOT (harvest_task_queue.queue_name = ANY(paused_queues.names)) \
               AND ( \
                   schedule_to_close_at IS NULL \
                   OR schedule_to_close_at > NOW() \
               ) \
               AND ( \
                   sticky_worker_id IS NULL \
                   OR sticky_worker_id = $1 \
                   OR sticky_until IS NULL \
                   OR sticky_until <= NOW() \
               ) \
               AND ( \
                   session_id IS NULL \
                   OR sticky_worker_id = $1 \
               ) \
               AND ( \
                   required_build_id IS NULL \
                   OR ($3 <> '' AND ( \
                       required_build_id = $3 \
                       OR EXISTS ( \
                           SELECT 1 FROM harvest_build_compat \
                           WHERE build_id = $3 \
                             AND compatible_with = harvest_task_queue.required_build_id \
                       ) \
                   )) \
               ) \
               AND ( \
                   task_type <> 'workflow' \
                   OR workflow_exec_id IS NULL \
                   OR NOT EXISTS ( \
                       SELECT 1 FROM harvest_workflow_executions e \
                       WHERE e.id = harvest_task_queue.workflow_exec_id \
                         AND e.state = 'PAUSED' \
                   ) \
               ) \
               {expired_gate}\
               AND ( \
                   task_type != 'activity' \
                   OR activity_name IS NULL \
                   OR required_capabilities IS NOT NULL \
                   OR NOT (activity_name = ANY($6)) \
               ) \
               {saturated_gate}\
               AND ( \
                   task_type != 'activity' \
                   OR activity_name IS NULL \
                   OR NOT (activity_name = ANY(paused_activities.names)) \
               ) \
               AND ( \
                   required_capabilities IS NULL \
                   OR NOT EXISTS ( \
                       SELECT 1 \
                       FROM jsonb_array_elements(required_capabilities) AS r(value) \
                       WHERE ( \
                           r.value ? 'Exact' AND ( \
                               worker_info.labels->>(r.value->'Exact'->>'key') IS NULL \
                               OR worker_info.labels->>(r.value->'Exact'->>'key') != (r.value->'Exact'->>'value') \
                           ) \
                       ) OR ( \
                           r.value ? 'In' AND ( \
                               worker_info.labels->>(r.value->'In'->>'key') IS NULL \
                               OR NOT ( \
                                   (r.value->'In'->'values') @> jsonb_build_array(worker_info.labels->>(r.value->'In'->>'key')) \
                               ) \
                           ) \
                       ) \
                   ) \
               ) \
               AND ( \
                   rate_limit_key IS NULL \
                   OR harvest_task_queue.activity_name = ANY($5) \
                   OR EXISTS ( \
                       SELECT 1 FROM harvest_rate_limit_buckets b \
                       WHERE b.key = harvest_task_queue.rate_limit_key \
                         AND {rate_limit_available} >= 1.0 \
                   ) \
               ) \
               AND ( \
                   $7::BOOL = FALSE \
                   OR (CASE WHEN sticky_worker_id = $1 AND sticky_until > NOW() THEN 1 ELSE 0 END) < $8 \
                   OR ( \
                       (CASE WHEN sticky_worker_id = $1 AND sticky_until > NOW() THEN 1 ELSE 0 END) = $8 \
                       AND (CASE \
                           WHEN $4::BIGINT IS NOT NULL AND $4::BIGINT > 0 \
                           THEN priority + FLOOR(EXTRACT(EPOCH FROM (NOW() - scheduled_at)) / $4::BIGINT)::INT \
                           ELSE priority \
                       END) < $9 \
                   ) \
                   OR ( \
                       (CASE WHEN sticky_worker_id = $1 AND sticky_until > NOW() THEN 1 ELSE 0 END) = $8 \
                       AND (CASE \
                           WHEN $4::BIGINT IS NOT NULL AND $4::BIGINT > 0 \
                           THEN priority + FLOOR(EXTRACT(EPOCH FROM (NOW() - scheduled_at)) / $4::BIGINT)::INT \
                           ELSE priority \
                       END) = $9 \
                       AND {due} > $10 \
                   ) \
                   OR ( \
                       (CASE WHEN sticky_worker_id = $1 AND sticky_until > NOW() THEN 1 ELSE 0 END) = $8 \
                       AND (CASE \
                           WHEN $4::BIGINT IS NOT NULL AND $4::BIGINT > 0 \
                           THEN priority + FLOOR(EXTRACT(EPOCH FROM (NOW() - scheduled_at)) / $4::BIGINT)::INT \
                           ELSE priority \
                       END) = $9 \
                       AND {due} = $10 AND id > $11 \
                   ) \
               ) \
             ORDER BY sticky_rank DESC, effective_priority DESC, claim_due_at ASC, id ASC \
             LIMIT $12::BIGINT \
             FOR UPDATE SKIP LOCKED"
        )
    });
    &QUERY
}

/// [`claim_task_batched_candidates_query`] with the cross-region DR fence
/// spliced in (issue #1823).
///
/// The splice is the one [`claim_task_query_fenced`] uses. It binds `$13`
/// shard id and `$14` pinned generation after the base query's `$1..$12`. A
/// stale generation selects zero candidates, so the walk claims nothing.
///
/// The probe guards the per-candidate attempts too. The batch fetch and every
/// attempt run in one transaction. The probe holds `ACCESS SHARE` on
/// `harvest_shard_generation` until that transaction ends. The bump needs
/// `ACCESS EXCLUSIVE`, so it cannot commit while a walk is in progress.
///
/// Known limit: a long walk holds that lock for its whole length. A
/// `harvest dr fence` that waits behind it gives up at its 5-second lock
/// timeout, and the operator runs it again. No claim is doubled.
#[must_use]
pub fn claim_task_batched_candidates_query_fenced() -> &'static str {
    static FENCED: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
        splice_dr_fence(claim_task_batched_candidates_query(), "$13", "$14", 1)
    });
    &FENCED
}

/// The `required_build_id`/`required_capabilities` eligibility predicate
/// [`claim_batched_candidate_attempt_query`] applies at three sites: the
/// claim itself, the rate-limit debit, and the forced bucket lock.
/// `row_ref` qualifies the row's own columns -- empty for `claimed`'s
/// direct `UPDATE ... WHERE`, `t.` for a correlated `EXISTS` alias.
/// `compat_ref` qualifies the one comparison against
/// `harvest_build_compat.compatible_with`. `claimed` already spelled
/// that one column with the full table name before this helper existed.
/// It keeps that spelling here too. `labels_expr` supplies the worker's
/// current labels. It is the shared `worker_info` CTE where that CTE is
/// already in scope. Or it is an inline lookup, for a caller that must
/// run before `worker_info` is defined.
pub(super) fn build_and_capability_eligibility_predicate(
    row_ref: &str,
    compat_ref: &str,
    labels_expr: &str,
) -> String {
    format!(
        "( \
             {row_ref}required_build_id IS NULL \
             OR ($10 <> '' AND ( \
                 {row_ref}required_build_id = $10 \
                 OR EXISTS ( \
                     SELECT 1 FROM harvest_build_compat \
                     WHERE build_id = $10 \
                       AND compatible_with = {compat_ref}required_build_id \
                 ) \
             )) \
         ) \
         AND ( \
             {row_ref}required_capabilities IS NULL \
             OR NOT EXISTS ( \
                 SELECT 1 \
                 FROM jsonb_array_elements({row_ref}required_capabilities) AS r(value) \
                 WHERE ( \
                     r.value ? 'Exact' AND ( \
                         {labels_expr}->>(r.value->'Exact'->>'key') IS NULL \
                         OR {labels_expr}->>(r.value->'Exact'->>'key') != (r.value->'Exact'->>'value') \
                     ) \
                 ) OR ( \
                     r.value ? 'In' AND ( \
                         {labels_expr}->>(r.value->'In'->>'key') IS NULL \
                         OR NOT ( \
                             (r.value->'In'->'values') @> jsonb_build_array({labels_expr}->>(r.value->'In'->>'key')) \
                         ) \
                     ) \
                 ) \
             ) \
         )"
    )
}

/// Wraps [`build_and_capability_eligibility_predicate`] in a correlated
/// `EXISTS` against this candidate's own row (`$2`). This is for a site
/// that has no `harvest_task_queue` row directly in scope.
/// `rate_limit_debit`'s `UPDATE` targets `harvest_rate_limit_buckets`.
/// The forced bucket lock has no `harvest_task_queue` reference at all
/// otherwise.
fn candidate_still_build_and_capability_eligible(labels_expr: &str) -> String {
    format!(
        "EXISTS ( \
             SELECT 1 FROM harvest_task_queue t \
             WHERE t.id = $2 \
               AND {predicate} \
         )",
        predicate = build_and_capability_eligibility_predicate("t.", "t.", labels_expr)
    )
}

/// The authoritative per-candidate claim attempt for [`claim_task_batched`].
///
/// Applied to one row [`claim_task_batched_candidates_query`] already
/// locked via `FOR UPDATE SKIP LOCKED`. Matches 0 rows in four cases.
/// The concurrency-key advisory lock is lost. The freshly-rechecked cap
/// is now saturated. The rate-limit bucket has no token. Or the deadline
/// recheck below fails. In every such case the caller moves on to the
/// next candidate in the batch. This mirrors [`claim_task_query`]'s
/// `claimed` CTE, scoped to one known row instead of joined through a
/// `candidate` CTE.
///
/// # Deadline recheck (review finding, not present in the first draft)
///
/// The batch scan's own `schedule_to_close_at > NOW()` filter uses
/// `NOW()`, frozen at transaction start. See [`claim_task_batched`]'s own
/// doc for why that freeze is load-bearing for the keyset cursor. A batch
/// search walking many candidates can take real wall-clock time. Up to
/// `batch_size * max_batches` attempts, with the default config.
///
/// A row's deadline can pass in REAL time while an earlier candidate is
/// still being tried. That row would incorrectly still read as
/// not-yet-expired against the batch scan's frozen snapshot. This query's
/// own `$9` check uses `clock_timestamp()` instead, which is never
/// frozen. So it catches that case even though the batch scan cannot.
/// This is the same shape the concurrency gate already uses: a soft
/// filter in the scan, plus an authoritative recheck at claim time.
///
/// The SAME `$9` check also gates `rate_limit_debit` (review finding,
/// not present in the first deadline-recheck draft). A data-modifying
/// CTE runs whether or not a later CTE uses its result. So without this,
/// an expired candidate would still debit a token even though `claimed`
/// always rejects it, recreating the leak
/// [`claim_batched_candidate_concurrency_probe_query`] exists to close.
///
/// Both checks read `now_ts`, a leading CTE that calls
/// `clock_timestamp()` exactly once (review finding, not present in the
/// first two-CTE draft). `clock_timestamp()` is volatile, so two direct
/// calls could return two different real times. That gap could let
/// `rate_limit_debit` commit a spend for a deadline `claimed` then
/// rejects, in the same statement. One materialized read removes the
/// gap: both writers see the identical value.
///
/// `now_ts` itself takes a `FOR UPDATE` lock on the same bucket row
/// `rate_limit_debit` locks next (review finding, not present in the
/// first `now_ts` draft). A plain, `FROM`-less `now_ts` could resolve
/// before that row lock, letting a concurrent lock holder's wait make
/// the captured time stale. The forced lock removes that gap: `now_ts`
/// cannot finish before the same wait `rate_limit_debit` would face.
///
/// That forced lock skips circuit-breaker-tracked activities, via the
/// same `NOT ($7 = ANY($8))` gate `rate_limit_debit`'s own `WHERE`
/// already uses (review finding, not present in the first forced-lock
/// draft). `rate_limit_debit` never touches the bucket row for such an
/// activity, so a bypassed claim has no reason to wait on it either.
///
/// The forced lock also gates on this candidate's own build-routing and
/// capability eligibility (a sixteenth review finding, the same class as
/// the circuit-breaker gate). `claimed` is certain to reject a
/// build-incompatible or capability-mismatched candidate. Without this
/// gate, the forced lock still waits on an unrelated transaction's
/// bucket row first. That wait would stall the whole batch walk behind
/// a lock the claim was never going to use.
/// [`build_and_capability_eligibility_predicate`] builds the shared
/// predicate `claimed` and `rate_limit_debit` also apply. This avoids a
/// third hand-copied literal. The forced lock's own copy reads the
/// worker's labels with an inline lookup, not the `worker_info` CTE. A
/// CTE cannot reference one defined after it. `now_ts` must stay the
/// query's leading CTE.
///
/// `rate_limit_available` (a further review finding) is
/// [`effective_available_tokens_expr`]'s own formula with every `NOW()`
/// replaced by `(SELECT ts FROM now_ts)`. The shared helper's `NOW()` is
/// correct for its other, fast-executing call sites; this one alone can
/// run long after transaction start. `last_refilled_at` reads that same
/// substituted value, never the raw `NOW()`, so it can never regress to
/// a time before what a concurrent transaction already committed.
///
/// `run_expired` re-checks the run deadline of the candidate (issue #1824).
/// The batch scan and this attempt are separate statements in one
/// transaction, and `NOW()` stays at the transaction start. So a run can
/// expire after the scan selected its task. The check reads the run on the
/// `now_ts` clock and takes no lock. It gates both `rate_limit_debit` and
/// `claimed`, so an expired run spends no token.
///
/// Binds: `$1` worker id, `$2` candidate row id, `$3` concurrency key,
/// `$4` concurrency cap, `$5` task type. Also `$6` rate limit key, `$7`
/// activity name, `$8` circuit-breaker-tracked activities, `$9` schedule-
/// to-close deadline, `$10` worker build id.
// The body is one SQL string literal; the line count is the query's, not
// control flow's -- the same allow `claim_task_query` carries.
#[allow(clippy::too_many_lines)]
#[must_use]
pub fn claim_batched_candidate_attempt_query() -> &'static str {
    static QUERY: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
        let rate_limit_available =
            effective_available_tokens_expr("b").replace("NOW()", "(SELECT ts FROM now_ts)");
        let inline_worker_labels =
            "COALESCE((SELECT labels FROM harvest_workers WHERE worker_id = $1), '{}'::jsonb)";
        let now_ts_eligibility =
            candidate_still_build_and_capability_eligible(inline_worker_labels);
        let debit_eligibility =
            candidate_still_build_and_capability_eligible("(SELECT labels FROM worker_info)");
        let claimed_eligibility = build_and_capability_eligibility_predicate(
            "",
            "harvest_task_queue.",
            "(SELECT labels FROM worker_info)",
        );
        format!(
            "WITH now_ts AS ( \
                 SELECT clock_timestamp() AS ts \
                 FROM (SELECT 1 AS one) base \
                 LEFT JOIN ( \
                     SELECT 1 AS x FROM harvest_rate_limit_buckets b \
                     WHERE $6::text IS NOT NULL AND NOT ($7 = ANY($8)) \
                       AND {now_ts_eligibility} AND b.key = $6 \
                     FOR UPDATE \
                 ) locked ON TRUE \
             ), \
             worker_info AS ( \
                 SELECT COALESCE((SELECT labels FROM harvest_workers WHERE worker_id = $1), '{{}}'::jsonb) AS labels \
             ), \
             run_expired AS ( \
                 SELECT EXISTS ( \
                     SELECT 1 FROM harvest_task_queue t \
                     JOIN harvest_workflow_executions e ON e.id = t.workflow_exec_id \
                     WHERE t.id = $2 \
                       AND e.state = 'RUNNING' \
                       AND (e.deadline_at < (SELECT ts FROM now_ts) \
                            OR e.chain_deadline_at < (SELECT ts FROM now_ts)) \
                 ) AS expired \
             ), \
             rate_limit_debit AS ( \
                 UPDATE harvest_rate_limit_buckets b \
                 SET tokens = {rate_limit_available} - 1.0, \
                     last_refilled_at = (SELECT ts FROM now_ts) \
                 WHERE b.key = $6 \
                   AND NOT ($7 = ANY($8)) \
                   AND {rate_limit_available} >= 1.0 \
                   AND ($9::timestamptz IS NULL OR $9::timestamptz > (SELECT ts FROM now_ts)) \
                   AND NOT (SELECT expired FROM run_expired) \
                   AND {debit_eligibility} \
                 RETURNING b.key AS debited_key \
             ), \
             claimed AS ( \
                 UPDATE harvest_task_queue \
                 SET state = 'RUNNING', worker_id = $1, \
                     started_at = (SELECT ts FROM now_ts), attempt = attempt + 1, \
                     wake_requested = FALSE \
                 WHERE id = $2 \
                   AND ( \
                       $3::text IS NULL \
                       OR ( \
                           pg_try_advisory_xact_lock(hashtext($3)::bigint) \
                           AND ( \
                               $4::int IS NULL \
                               OR ( \
                                   SELECT COUNT(*) FROM harvest_task_queue recheck \
                                   WHERE recheck.concurrency_key = $3 \
                                     AND recheck.task_type = $5 \
                                     AND recheck.state = 'RUNNING' \
                                     AND recheck.worker_id IS NOT NULL \
                               ) < $4 \
                           ) \
                       ) \
                   ) \
                   AND ( \
                       $6::text IS NULL \
                       OR $7 = ANY($8) \
                       OR EXISTS (SELECT 1 FROM rate_limit_debit WHERE debited_key = $6) \
                   ) \
                   AND ( \
                       $9::timestamptz IS NULL \
                       OR $9::timestamptz > (SELECT ts FROM now_ts) \
                   ) \
                   AND NOT (SELECT expired FROM run_expired) \
                   AND {claimed_eligibility} \
                 RETURNING harvest_task_queue.* \
             ) \
             SELECT * FROM claimed"
        )
    });
    &QUERY
}

/// A read-only probe: would this candidate's concurrency gate pass right
/// now?
///
/// [`try_claim_batched_candidate`] runs this BEFORE
/// [`claim_batched_candidate_attempt_query`], and skips straight to the
/// next candidate on `false` -- never running the rate-limit debit at all.
///
/// # Why this exists (review finding, not present in the first draft)
///
/// Without this probe, walking a batch debits a rate-limit token for
/// EVERY candidate tried, even one the concurrency gate was always going
/// to reject. An adversarial batch can share both a saturated
/// `concurrency_key` and a `rate_limit_key` across many rows -- exactly
/// ledger #4/#5's own poisoned-row shape. Each rejected candidate would
/// still debit a token before failing. So one `claim_task_batched()` call
/// could leak up to `batch_size * max_batches` tokens from one bucket. The
/// single-row path bounds this leak at one token per claim attempt
/// (documented above [`claim_task_on_shard`]). Batching must not multiply
/// it. This probe restores that same one-token bound: the rate-limit debit
/// now only ever runs for a candidate whose concurrency gate already
/// passed.
///
/// Binds: `$1` concurrency key, `$2` concurrency cap, `$3` task type --
/// the same three columns [`claim_batched_candidate_attempt_query`]'s own
/// concurrency check reads. Takes the SAME `pg_try_advisory_xact_lock` this
/// candidate's later claim attempt (if any) will also take. The lock is
/// transaction-scoped and reentrant. Re-acquiring it here is a no-op, not
/// a second lock. Holding it from here blocks every other claimer from
/// starting new `RUNNING` work under this key, until this transaction
/// ends. The probe counts under the snapshot of its own statement, which
/// predates the lock, so it can miss a claim that committed just before.
/// The claim attempt counts again in a fresh snapshot, under the lock, and
/// that count is the authoritative one.
#[must_use]
pub const fn claim_batched_candidate_concurrency_probe_query() -> &'static str {
    "SELECT ( \
         $1::text IS NULL \
         OR ( \
             pg_try_advisory_xact_lock(hashtext($1)::bigint) \
             AND ( \
                 $2::int IS NULL \
                 OR ( \
                     SELECT COUNT(*) FROM harvest_task_queue recheck \
                     WHERE recheck.concurrency_key = $1 \
                       AND recheck.task_type = $3 \
                       AND recheck.state = 'RUNNING' \
                       AND recheck.worker_id IS NOT NULL \
                 ) < $2 \
             ) \
         ) \
     ) AS passes"
}

/// One row from [`claim_task_batched_candidates_query`]: the columns needed
/// to walk the batch and attempt a claim. Also carries the sort key used to
/// resume from a keyset cursor on the next batch.
#[derive(diesel::QueryableByName, Debug, Clone)]
struct BatchedClaimCandidate {
    #[diesel(sql_type = diesel::sql_types::Uuid)]
    id: Uuid,
    #[diesel(sql_type = diesel::sql_types::Text)]
    task_type: String,
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Text>)]
    concurrency_key: Option<String>,
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Integer>)]
    concurrency_cap: Option<i32>,
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Text>)]
    rate_limit_key: Option<String>,
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Text>)]
    activity_name: Option<String>,
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Timestamptz>)]
    #[diesel(deserialize_as = crate::time::sql::NullableTimestamp)]
    schedule_to_close_at: Option<Timestamp>,
    #[diesel(sql_type = diesel::sql_types::Timestamptz)]
    #[diesel(deserialize_as = crate::time::sql::SqlTimestamp)]
    claim_due_at: Timestamp,
    #[diesel(sql_type = diesel::sql_types::Integer)]
    sticky_rank: i32,
    #[diesel(sql_type = diesel::sql_types::Integer)]
    effective_priority: i32,
}

/// Keyset cursor resuming [`claim_task_batched_candidates_query`] just past
/// the last row of an exhausted batch.
///
/// Four columns, not three: `claim_due_at` and `effective_priority` commonly
/// tie across many rows in the same fixture (shared enqueue timestamp,
/// shared priority). A cursor without `id` as a final tiebreak silently
/// drops every row tied with the batch's own last row. That drop is not
/// just once, but from every later batch too
/// (`docs/assays/0005-claim-batched-seek-and-refine.md`, post-review item
/// 1).
///
/// The third column is the claim-order due time, not `scheduled_at` (issue
/// #1824). The cursor must compare the same key the scan sorts on.
#[derive(Debug, Clone, Copy)]
struct BatchCursor {
    sticky_rank: i32,
    effective_priority: i32,
    claim_due_at: Timestamp,
    id: Uuid,
}

impl From<&BatchedClaimCandidate> for BatchCursor {
    fn from(row: &BatchedClaimCandidate) -> Self {
        Self {
            sticky_rank: row.sticky_rank,
            effective_priority: row.effective_priority,
            claim_due_at: row.claim_due_at,
            id: row.id,
        }
    }
}

/// Tuning knobs for [`claim_task_batched`] (issue #1340).
///
/// Both fields are stubs, not principled bounds. They are picked to match
/// `docs/assays/0005-claim-batched-seek-and-refine.md`'s own fixed `B=50`,
/// so a follow-up measurement stays comparable -- not because 50 is proven
/// optimal. A bigger batch amortizes round trips further, but locks more
/// rows per attempt. A smaller one locks fewer rows, but needs more
/// batches against a deep adversarial backlog. `max_batches` bounds how
/// far one claim attempt searches before giving up. It then leaves the
/// remaining rows for the next poll cycle. This is the "seek and refine"
/// trade issue #1340 names. No single claim is guaranteed the best
/// eligible row across the whole backlog any more, only across
/// `batch_size * max_batches` of it.
#[derive(Debug, Clone, Copy)]
pub struct BatchedClaimConfig {
    /// Candidate rows fetched per batch.
    pub batch_size: i64,
    /// Batches searched before this claim attempt gives up and returns
    /// `None`, leaving every unvisited row `PENDING` for the next poll.
    pub max_batches: u32,
}

impl Default for BatchedClaimConfig {
    fn default() -> Self {
        Self {
            batch_size: 50,
            max_batches: 20,
        }
    }
}

/// Fetch one ordered batch of claim candidates, optionally resuming past
/// `cursor`. See [`claim_task_batched_candidates_query`] for the predicate.
///
/// `fence` is the `(shard, generation)` pair from [`fence_binding`]. `Some`
/// issues the fenced query; `None` issues the unchanged one.
#[allow(clippy::too_many_arguments)]
async fn fetch_claim_batch(
    conn: &mut AsyncPgConnection,
    queues: &[String],
    worker_id: &str,
    worker_build_id: &str,
    aging_secs_i64: Option<i64>,
    circuit_breaker_activities: &[String],
    ineligible_activities: &[String],
    cursor: Option<BatchCursor>,
    batch_size: i64,
    fence: Option<&(Vec<i32>, Vec<i64>)>,
) -> HarvestResult<Vec<BatchedClaimCandidate>> {
    let query = if fence.is_some() {
        claim_task_batched_candidates_query_fenced()
    } else {
        claim_task_batched_candidates_query()
    };
    let query = diesel::sql_query(query)
        .bind::<diesel::sql_types::Text, _>(worker_id)
        .bind::<diesel::sql_types::Array<diesel::sql_types::Text>, _>(queues)
        .bind::<diesel::sql_types::Text, _>(worker_build_id)
        .bind::<diesel::sql_types::Nullable<diesel::sql_types::BigInt>, _>(aging_secs_i64)
        .bind::<diesel::sql_types::Array<diesel::sql_types::Text>, _>(circuit_breaker_activities)
        .bind::<diesel::sql_types::Array<diesel::sql_types::Text>, _>(ineligible_activities)
        .bind::<diesel::sql_types::Bool, _>(cursor.is_some())
        .bind::<diesel::sql_types::Nullable<diesel::sql_types::Integer>, _>(
            cursor.map(|c| c.sticky_rank),
        )
        .bind::<diesel::sql_types::Nullable<diesel::sql_types::Integer>, _>(
            cursor.map(|c| c.effective_priority),
        )
        .bind::<diesel::sql_types::Nullable<diesel::sql_types::Timestamptz>, _>(
            cursor.map(|c| c.claim_due_at).to_diesel(),
        )
        .bind::<diesel::sql_types::Nullable<diesel::sql_types::Uuid>, _>(cursor.map(|c| c.id))
        .bind::<diesel::sql_types::BigInt, _>(batch_size);
    let rows: Result<Vec<BatchedClaimCandidate>, diesel::result::Error> = match fence {
        None => query.load(conn).await,
        Some((fence_shards, generations)) => {
            query
                .bind::<diesel::sql_types::Array<diesel::sql_types::Integer>, _>(fence_shards)
                .bind::<diesel::sql_types::Array<diesel::sql_types::BigInt>, _>(generations)
                .load(conn)
                .await
        }
    };
    rows.map_err(crate::error::database_error)
}

/// The database's own clock (review finding, fourteenth bug in the
/// module doc above). A fast deadline pre-check that compared against
/// the worker host's `Timestamp::now()` instead could reject a candidate.
/// The database's `clock_timestamp()` is the authoritative source
/// every other deadline check here trusts. It would still consider
/// that candidate live, whenever the host clock runs ahead of the
/// database's. No table access, so this never waits on a lock.
pub async fn db_now(conn: &mut AsyncPgConnection) -> HarvestResult<Timestamp> {
    #[derive(diesel::QueryableByName)]
    struct Now {
        #[diesel(sql_type = diesel::sql_types::Timestamptz)]
        #[diesel(deserialize_as = crate::time::sql::SqlTimestamp)]
        now: Timestamp,
    }
    let row: Now = diesel::sql_query("SELECT clock_timestamp() AS now")
        .cache_prepared()
        .get_result(conn)
        .await
        .map_err(crate::error::database_error)?;
    Ok(row.now)
}

/// Run [`claim_batched_candidate_concurrency_probe_query`] for one
/// candidate. Only called when `candidate.concurrency_key` is `Some` --
/// see [`try_claim_batched_candidate`].
async fn concurrency_probe_passes(
    conn: &mut AsyncPgConnection,
    candidate: &BatchedClaimCandidate,
) -> HarvestResult<bool> {
    #[derive(diesel::QueryableByName)]
    struct Passes {
        #[diesel(sql_type = diesel::sql_types::Bool)]
        passes: bool,
    }
    let row: Passes = diesel::sql_query(claim_batched_candidate_concurrency_probe_query())
        .bind::<diesel::sql_types::Nullable<diesel::sql_types::Text>, _>(
            candidate.concurrency_key.as_deref(),
        )
        .bind::<diesel::sql_types::Nullable<diesel::sql_types::Integer>, _>(
            candidate.concurrency_cap,
        )
        .bind::<diesel::sql_types::Text, _>(&candidate.task_type)
        .get_result(conn)
        .await
        .map_err(crate::error::database_error)?;
    Ok(row.passes)
}

/// Attempt to claim one already-locked candidate.
///
/// `Ok(None)` means the authoritative recheck failed: the lock was lost,
/// the cap is now saturated, or there is no rate token. That is not an
/// error, just "try the next candidate in the batch".
///
/// Rejects an already-expired `schedule_to_close_at` first, against a
/// fresh [`db_now`] read, before issuing the attempt query
/// (review finding, twelfth bug in the module doc above). Reading the
/// database's own clock rather than the host's is the fourteenth
/// bug's fix. Such a candidate can never claim, regardless of what
/// its own bucket protects, so it must not pay for that bucket's lock
/// wait too.
///
/// Checks the concurrency gate with
/// [`claim_batched_candidate_concurrency_probe_query`] next, for any
/// candidate that carries a concurrency key. A rejected candidate never
/// reaches the rate-limit debit at all -- see that probe's own doc
/// comment for the leak this prevents.
///
/// Passes `worker_build_id` through so the attempt query's own `WHERE`
/// can re-check build-routing compatibility (review finding, thirteenth
/// bug in the module doc above). The batch scan already filtered on it,
/// but only as of scan time -- this candidate's own attempt is a later,
/// separate statement.
async fn try_claim_batched_candidate(
    conn: &mut AsyncPgConnection,
    candidate: &BatchedClaimCandidate,
    worker_id: &str,
    worker_build_id: &str,
    circuit_breaker_activities: &[String],
) -> HarvestResult<Option<TaskQueueItem>> {
    if let Some(deadline) = candidate.schedule_to_close_at
        && deadline <= db_now(conn).await?
    {
        return Ok(None);
    }

    if candidate.concurrency_key.is_some() && !concurrency_probe_passes(conn, candidate).await? {
        return Ok(None);
    }

    let mut rows: Vec<TaskQueueItem> = diesel::sql_query(claim_batched_candidate_attempt_query())
        .bind::<diesel::sql_types::Text, _>(worker_id)
        .bind::<diesel::sql_types::Uuid, _>(candidate.id)
        .bind::<diesel::sql_types::Nullable<diesel::sql_types::Text>, _>(
            candidate.concurrency_key.as_deref(),
        )
        .bind::<diesel::sql_types::Nullable<diesel::sql_types::Integer>, _>(
            candidate.concurrency_cap,
        )
        .bind::<diesel::sql_types::Text, _>(&candidate.task_type)
        .bind::<diesel::sql_types::Nullable<diesel::sql_types::Text>, _>(
            candidate.rate_limit_key.as_deref(),
        )
        .bind::<diesel::sql_types::Nullable<diesel::sql_types::Text>, _>(
            candidate.activity_name.as_deref(),
        )
        .bind::<diesel::sql_types::Array<diesel::sql_types::Text>, _>(circuit_breaker_activities)
        .bind::<diesel::sql_types::Nullable<diesel::sql_types::Timestamptz>, _>(
            candidate.schedule_to_close_at.to_diesel(),
        )
        .bind::<diesel::sql_types::Text, _>(worker_build_id)
        .load(conn)
        .await
        .map_err(crate::error::database_error)?;
    Ok(rows.pop())
}

/// Batched seek-and-refine claim (issue #1340).
///
/// See the module doc above [`claim_task_batched_candidates_query`] for
/// scope, the mechanism, and what remains unmeasured before this could
/// become the default claim path.
///
/// Same transaction shape as [`claim_task_on_shard`]: one `READ COMMITTED`
/// transaction. A mid-flight re-check failure rolls the claim back, instead
/// of stranding a `RUNNING` row no worker holds. Every batch fetch and
/// every candidate attempt runs inside it. So `NOW()` -- and therefore
/// every candidate's `effective_priority` -- is the same value across every
/// batch this attempt fetches. Postgres freezes `NOW()` at transaction
/// start, not per statement. Priority aging therefore cannot drift the
/// keyset cursor's sort key between batches of the same attempt.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on query failure.
#[allow(clippy::too_many_arguments)]
pub async fn claim_task_batched(
    conn: &mut AsyncPgConnection,
    queues: &[String],
    worker_id: &str,
    worker_build_id: &str,
    priority_aging_secs: Option<u32>,
    circuit_breaker_activities: &[String],
    ineligible_activities: &[String],
    config: BatchedClaimConfig,
) -> HarvestResult<Option<TaskQueueItem>> {
    claim_task_batched_on_shard(
        conn,
        queues,
        worker_id,
        worker_build_id,
        priority_aging_secs,
        circuit_breaker_activities,
        ineligible_activities,
        config,
        None,
    )
    .await
}

/// [`claim_task_batched`], told which shard this connection serves, so the
/// cross-region DR fence applies (issue #1823).
///
/// `shard` works as in [`claim_task_on_shard`]. `None` resolves through the
/// fence registry's default shard. With no pin for the resolved shard, the
/// batch scan is the unchanged statement. With a pin, a worker on a
/// superseded generation claims nothing and changes no row.
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on query failure.
#[allow(clippy::too_many_arguments)]
pub async fn claim_task_batched_on_shard(
    conn: &mut AsyncPgConnection,
    queues: &[String],
    worker_id: &str,
    worker_build_id: &str,
    priority_aging_secs: Option<u32>,
    circuit_breaker_activities: &[String],
    ineligible_activities: &[String],
    config: BatchedClaimConfig,
    shard: Option<crate::types::ShardId>,
) -> HarvestResult<Option<TaskQueueItem>> {
    let aging_secs_i64: Option<i64> = priority_aging_secs.map(i64::from);
    let fence = fence_binding(shard);
    let batch_size = config.batch_size.max(1);
    let max_batches = config.max_batches.max(1);

    let mut tx = conn.build_transaction().read_committed();
    let outcome: ClaimOutcome = tx
        .run(
            async |conn: &mut AsyncPgConnection| -> HarvestResult<ClaimOutcome> {
                let mut cursor: Option<BatchCursor> = None;
                for _ in 0..max_batches {
                    let batch = fetch_claim_batch(
                        conn,
                        queues,
                        worker_id,
                        worker_build_id,
                        aging_secs_i64,
                        circuit_breaker_activities,
                        ineligible_activities,
                        cursor,
                        batch_size,
                        fence.as_ref(),
                    )
                    .await?;
                    let fetched = batch.len();

                    for candidate in &batch {
                        if let Some(task) = try_claim_batched_candidate(
                            conn,
                            candidate,
                            worker_id,
                            worker_build_id,
                            circuit_breaker_activities,
                        )
                        .await?
                        {
                            return apply_post_claim_rechecks(conn, task, worker_id).await;
                        }
                    }

                    let Some(last) = batch.last() else {
                        // Empty batch: no PENDING row anywhere past the cursor.
                        return Ok(ClaimOutcome::Empty);
                    };
                    cursor = Some(BatchCursor::from(last));
                    if fetched < usize::try_from(batch_size).unwrap_or(usize::MAX) {
                        // A short batch means the scan reached the end of the
                        // matching backlog -- no next batch to fetch.
                        return Ok(ClaimOutcome::Empty);
                    }
                }
                Ok(ClaimOutcome::Empty)
            },
        )
        .await?;

    match outcome {
        ClaimOutcome::Claimed(task) => Ok(Some(*task)),
        ClaimOutcome::Released(task_id) => {
            record_pending_hints(conn, &[task_id]).await;
            Ok(None)
        }
        ClaimOutcome::Empty => Ok(None),
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------
