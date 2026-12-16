//! The SQL text of the claim statement, built from macros at compile time.

/// How long a new start yields to continuations at equal priority (issue #1824).
///
/// [`CLAIM_ORDER_DUE_SQL`] spells the same value as an SQL interval.
pub const NEW_START_HANDICAP_SECS: u32 = 30;

/// The claim-order due time of a `harvest_task_queue` row (issue #1824).
///
/// A new start is the first workflow task of a freshly admitted run. The
/// workflow start path sets `new_start` on that row. A claim increments
/// `attempt`, so the row stops being a new start. A claim that is given back
/// restores `attempt` to 0, and the row is a new start again. A wake reuses
/// the same row.
///
/// Every other task is a continuation. That includes an activity task and a
/// woken workflow task. It also includes the first task of a child, a
/// continue-as-new, a reset fork, a workflow retry or a DLQ redrive. Each of
/// these extends admitted work. The admission gate uses a similar split. A
/// non-destructive fork (issue #2000) is admitted as a fresh start, so its
/// first task is a new start.
///
/// A new start sorts as if it were due [`NEW_START_HANDICAP_SECS`] later. So
/// at equal priority, a continuation goes first under a backlog. The
/// handicap is fixed, so a new start that waits longer competes FIFO again.
/// That bounds starvation without a separate ageing term.
///
/// The term sorts after the effective priority, so an explicit priority still
/// wins. Priority ageing (`priority_aging_secs`) reads `scheduled_at`, not
/// this term. An ageing interval below the handicap can lift an aged new
/// start above a fresh continuation.
/// The full scan already sorts on a `CASE` key, so this adds no sort that
/// an index could have saved. See `docs/performance.md`, issue #1177. The
/// seek window walks `scheduled_at` inside each head instead (issue #1971).
macro_rules! claim_order_due_sql {
    () => {
        "(scheduled_at + CASE WHEN new_start AND attempt = 0 \
         THEN INTERVAL '30 seconds' ELSE INTERVAL '0 seconds' END)"
    };
}

/// The `claim_order_due_sql!` text as a value, for shape tests.
pub const CLAIM_ORDER_DUE_SQL: &str = claim_order_due_sql!();

/// Rows the claim reads from the head of each queue (issue #1971).
pub const CLAIM_SEEK_WINDOW: i64 = 32;

/// Rows the deep window reads from each held queue head (issue #2420).
///
/// The deep window runs only when peer claims hold the window rows. With
/// fewer claims than this in flight on one head, the claim stays off the
/// full scan.
pub const CLAIM_DEEP_SEEK_WINDOW: i64 = 256;

/// The error prefix on a task that the timeout scanner fails (issue #1824).
///
/// The claim never hands out a task of an expired run. See
/// [`EXPIRED_RUN_GATE_SQL`]. The scanner then times out the run and fails
/// each open task with this prefix on its error.
pub const DEADLINE_EXCEEDED_ERROR: &str = "deadline_exceeded";

/// The runs that are past a deadline, for the claim gate (issue #1824).
///
/// The predicate is the timeout scanner's own: a `RUNNING` run with a past
/// `deadline_at` or `chain_deadline_at`. A `PAUSED` run is not in the set,
/// because a resume moves its deadline forward. The set is small, because
/// the scanner clears it once per poll interval.
///
/// Each deadline has its own partial index, so the CTE reads each one in its
/// own branch. An `OR` needs a bitmap scan to use both indexes. The default
/// claim turns bitmap scans off (issue #1971), so an `OR` would scan every run. A
/// run past both deadlines appears twice. The gates test membership only, so
/// the duplicate has no effect.
///
/// The CTE is `MATERIALIZED`, so it runs once per claim, not once per row. It
/// only reads the run rows and takes no lock. A lock here would invert the
/// scanner's order, which locks the run before its task rows.
macro_rules! expired_runs_cte_sql {
    () => {
        "expired_runs AS MATERIALIZED ( \
             SELECT id FROM harvest_workflow_executions \
             WHERE state = 'RUNNING' AND deadline_at < NOW() \
             UNION ALL \
             SELECT id FROM harvest_workflow_executions \
             WHERE state = 'RUNNING' AND chain_deadline_at < NOW() \
         )"
    };
}

/// Leading marker of a saturated activity name in the `$6` claim array
/// (issue #1836).
///
/// `$6` holds the names with unmet requirements. The worker also adds each
/// activity type at its adaptive limit, with this marker in front. A cost
/// hold adds each type that it holds the same way (autumn#1720).
/// `Worker::new` rejects a registered name that starts with the marker.
pub const SATURATED_ACTIVITY_MARKER: char = '\u{1}';

/// The claim predicate that skips an activity type at its adaptive limit
/// (issue #1836).
///
/// The `$6` gate above it does not apply to a row with
/// `required_capabilities`. This gate applies to every activity row. The
/// array subquery reads only `$6`, so Postgres runs it once per statement.
macro_rules! saturated_activity_gate_sql {
    () => {
        "AND ( \
                   task_type != 'activity' \
                   OR activity_name IS NULL \
                   OR NOT (activity_name = ANY(ARRAY( \
                       SELECT substr(marked, 2) FROM unnest($6::text[]) AS marked \
                       WHERE left(marked, 1) = chr(1) \
                   ))) \
               ) "
    };
}

/// The `candidate` predicate that skips a task of an expired run (issue #1824).
///
/// The task stays `PENDING`. No worker runs it, and the claim spends no
/// attempt, rate-limit token or concurrency slot on it. The claim takes the
/// next eligible row instead. Without this gate, a task of an expired run can
/// run in the gap before the scanner tick.
macro_rules! expired_run_gate_sql {
    () => {
        "AND ( \
                   workflow_exec_id IS NULL \
                   OR NOT EXISTS ( \
                       SELECT 1 FROM expired_runs x \
                       WHERE x.id = harvest_task_queue.workflow_exec_id \
                   ) \
               ) "
    };
}

/// The override-expiry-aware available-tokens formula, as SQL text, for the
/// `b` alias (issue #945).
///
/// This must render exactly what [`effective_available_tokens_expr`] computes
/// at runtime. `claim_task_query` and `oldest_pending_ages_query` need the
/// formula as compile-time SQL text: one is built by `concat!`-only macros,
/// and the other is a `pub const fn` body. Neither can call a runtime
/// helper. This macro gives both the one formula instead of a hand-typed
/// copy at each site. `rate_limit_available_sql_matches_the_effective_available_tokens_expr`
/// pins it to the helper.
macro_rules! rate_limit_available_sql {
    () => {
        "LEAST(COALESCE(CASE WHEN b.override_expires_at > NOW() THEN b.override_burst ELSE NULL END, b.burst), b.tokens + GREATEST(0, EXTRACT(EPOCH FROM (LEAST(COALESCE(b.override_expires_at, b.last_refilled_at), NOW()) - b.last_refilled_at))) * COALESCE(b.override_refill_rate, b.refill_rate) + GREATEST(0, EXTRACT(EPOCH FROM (NOW() - GREATEST(COALESCE(b.override_expires_at, b.last_refilled_at), b.last_refilled_at)))) * b.refill_rate)"
    };
}

/// The run-deadline re-check after the bucket lock, for the single-row
/// claim (issue #1824).
///
/// `rate_limit_debit` can wait on its bucket row lock. The run deadline can
/// pass during that wait, and `NOW()` stays at the statement start. So
/// `fresh_now` takes the bucket lock first and only then reads
/// `clock_timestamp()`. The batched attempt uses the same order in its
/// `now_ts` CTE. A task with no rate-limit debit takes no lock here.
///
/// `run_expired_now` checks the run of the candidate against that time. It
/// reads the run row and takes no lock. Both `rate_limit_debit` and
/// `claimed` require it to be false. So a run that expires during the wait
/// gets no token and no claim.
macro_rules! fresh_run_deadline_ctes_sql {
    () => {
        "fresh_now AS MATERIALIZED ( \
             SELECT clock_timestamp() AS ts \
             FROM (SELECT 1 AS one) base \
             LEFT JOIN ( \
                 SELECT 1 AS x FROM harvest_rate_limit_buckets b \
                 JOIN candidate c ON b.key = c.rate_limit_key \
                 WHERE NOT (c.activity_name = ANY($5)) \
                 FOR UPDATE OF b \
             ) locked ON TRUE \
         ), \
         run_expired_now AS MATERIALIZED ( \
             SELECT EXISTS ( \
                 SELECT 1 FROM candidate c \
                 JOIN harvest_workflow_executions e ON e.id = c.workflow_exec_id \
                 WHERE e.state = 'RUNNING' \
                   AND (e.deadline_at < (SELECT ts FROM fresh_now) \
                        OR e.chain_deadline_at < (SELECT ts FROM fresh_now)) \
             ) AS expired \
         )"
    };
}

/// The `fresh_run_deadline_ctes_sql!` text as a value, for shape tests.
pub const FRESH_RUN_DEADLINE_CTES_SQL: &str = fresh_run_deadline_ctes_sql!();

/// The `expired_runs_cte_sql!` text as a value, for shape tests.
pub const EXPIRED_RUNS_CTE_SQL: &str = expired_runs_cte_sql!();

/// The `expired_run_gate_sql!` text as a value, for shape tests.
pub const EXPIRED_RUN_GATE_SQL: &str = expired_run_gate_sql!();

/// The [`CLAIM_SEEK_WINDOW`] value as SQL text, for `concat!`.
macro_rules! claim_seek_window_sql {
    () => {
        "32"
    };
}

/// The [`CLAIM_DEEP_SEEK_WINDOW`] value as SQL text, for `concat!`.
macro_rules! claim_deep_seek_window_sql {
    () => {
        "256"
    };
}

/// The claim gates that read only the row and constant arrays (issue #1971).
///
/// Each gated scan applies them: the three candidate scans and `seek_held`.
/// So does each head scan of the seek window. A row they reject is
/// ineligible. So a head scan may skip it, and the window guard stays
/// exact.
macro_rules! claim_row_local_gates_sql {
    () => {
        concat!(
            "AND ( \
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
                   task_type != 'activity' \
                   OR activity_name IS NULL \
                   OR required_capabilities IS NOT NULL \
                   OR NOT (activity_name = ANY($6)) \
               ) ",
            saturated_activity_gate_sql!(),
            "AND ( \
                   task_type != 'activity' \
                   OR activity_name IS NULL \
                   OR NOT (activity_name = ANY(paused_activities.names)) \
               ) "
        )
    };
}

/// The row-local gates in the form that a head scan applies (issue #1971).
///
/// Each gate here is implied by a gate of `claim_row_local_gates_sql!`, so
/// a row it skips is ineligible. The three activity-name gates sit in one
/// `CASE`. Their arrays come from a CTE, a bind and a subquery, so the
/// planner cannot read them at plan time. In their plain form it may then estimate
/// that almost no row passes, for example when one activity type fills the
/// queue. It then reads the whole head with a bitmap scan instead of
/// stopping after the window. The planner gives a `CASE` a fixed default
/// estimate, so the head stays a bounded index scan.
///
/// A head scan reads past each row that these gates skip. A long run of
/// skipped rows at a queue head costs one heap read per row on each claim.
/// Live pins to other workers are one example.
macro_rules! claim_head_gates_sql {
    () => {
        "AND ( \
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
         AND CASE \
             WHEN task_type = 'activity' \
                  AND activity_name = ANY(paused_activities.names) THEN FALSE \
             WHEN task_type = 'activity' AND required_capabilities IS NULL \
                  AND activity_name = ANY($6) THEN FALSE \
             WHEN task_type = 'activity' AND activity_name = ANY(ARRAY( \
                  SELECT substr(marked, 2) FROM unnest($6::text[]) AS marked \
                  WHERE left(marked, 1) = chr(1) \
             )) THEN FALSE \
             ELSE TRUE \
         END "
    };
}

/// The claim sort key, by rank, then priority, then due time.
macro_rules! claim_order_by_sql {
    () => {
        concat!(
            "ORDER BY \
                 CASE \
                     WHEN sticky_worker_id = $1 AND sticky_until > NOW() THEN 1 \
                     ELSE 0 \
                 END DESC, \
                 CASE \
                     WHEN $4::BIGINT IS NOT NULL AND $4::BIGINT > 0 \
                     THEN priority + FLOOR(EXTRACT(EPOCH FROM (NOW() - scheduled_at)) / $4::BIGINT)::INT \
                     ELSE priority \
                 END DESC, ",
            claim_order_due_sql!(),
            " ASC "
        )
    };
}

/// The claim gates of one candidate scan, after the queue-pause test.
///
/// `$counts` names the running-count CTE that the concurrency gate reads.
/// Each candidate scan and `seek_held` use this text, so every gate is the
/// same in each.
///
/// Clone-class note: this macro expands the `required_build_id` and
/// `required_capabilities` eligibility checks. jscpd (min-tokens 50,
/// min-lines 5) finds two matches against
/// [`claim_task_batched_candidates_query`]: 97 and 211 tokens, about 50
/// lines total. Both copies use the same `$3` bind. Both read
/// `worker_info.labels` and `harvest_task_queue.`.
///
/// [`build_and_capability_eligibility_predicate`] already names and shares
/// this exact rule across three other sites, from issue #1340's bug 13
/// chain. This pair cannot call that function as written. That function
/// takes a runtime `String` for a `$10`-bound query. This macro, and
/// [`claim_task_batched_candidates_query`]'s own body, must stay the
/// compile-time `concat!` text that [`claim_task_query`]'s `const fn`
/// return relies on.
///
/// A merge needs either a second `concat!`-only macro carrying the `$3`
/// bind, or giving up `claim_task_query`'s const-ness. That is a tradeoff
/// on the hottest claim path (#2651, #2652), not a drop-in change. No
/// direct co-change or missed-fix ties these two copies to each other.
/// Both trace to one shared origin, commit 7bf37898 (#1971, #2052). The
/// duplication stays. A merge here needs sign-off from someone who can
/// re-run the Ledger profile and the claim perf repro. See the issue
/// #1340 scope note on [`claim_task_batched_candidates_query`].
macro_rules! claim_candidate_gates_sql {
    ($counts:literal) => {
        concat!(
            claim_row_local_gates_sql!(),
            "AND ( \
                   concurrency_key IS NULL \
                   OR concurrency_cap IS NULL \
                   OR COALESCE(( \
                       SELECT rc.running_count FROM ",
            $counts,
            " rc \
                       WHERE rc.concurrency_key = harvest_task_queue.concurrency_key \
                         AND rc.task_type = harvest_task_queue.task_type \
                   ), 0) < harvest_task_queue.concurrency_cap \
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
               ) ",
            expired_run_gate_sql!(),
            "AND ( \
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
                         AND ",
            rate_limit_available_sql!(),
            " >= 1.0 \
                   ) \
               ) ",
        )
    };
}

/// The rate-limit gate of `claim_candidate_gates_sql!`, on one line.
///
/// The lean claim replaces this exact text with a NULL test. See
/// `claim_window::lean_claim_sql`. The macro keeps its own copy, so a change
/// there makes the lean derivation panic at first use.
pub(super) const CLAIM_RATE_LIMIT_GATE_SQL: &str = concat!(
    "AND ( rate_limit_key IS NULL OR harvest_task_queue.activity_name = ANY($5) \
     OR EXISTS ( SELECT 1 FROM harvest_rate_limit_buckets b \
     WHERE b.key = harvest_task_queue.rate_limit_key AND ",
    rate_limit_available_sql!(),
    " >= 1.0 ) ) "
);

/// A candidate scan of the claim query: the full scan or the window scan.
///
/// `$name` names the CTE. `$counts` names the running-count CTE. `$rows` is
/// the row test: the queue and state test for the full scan, the state test
/// alone for the window scan. `$extra` is a predicate after the queue-pause
/// test.
macro_rules! claim_candidate_scan_sql {
    ($name:literal, $counts:literal, [$($rows:tt)*], [$($extra:tt)*]) => {
        concat!(
            $name,
            " AS ( ",
            claim_candidate_rows_sql!($counts, [$($rows)*], [$($extra)*]),
            claim_order_by_sql!(),
            "LIMIT 1 FOR UPDATE SKIP LOCKED \
        )"
        )
    };
}

/// The eligible rows of one candidate scan, with no sort and no lock.
///
/// Each candidate scan and `seek_held` read this text, so each one applies
/// every claim gate. The arguments are those of `claim_candidate_scan_sql!`.
macro_rules! claim_candidate_rows_sql {
    ($counts:literal, [$($rows:tt)*], [$($extra:tt)*]) => {
        concat!(
            "SELECT id, task_type, concurrency_key, concurrency_cap, rate_limit_key, activity_name, \
                    workflow_exec_id \
             FROM harvest_task_queue \
             CROSS JOIN worker_info \
             CROSS JOIN paused_queues \
             CROSS JOIN paused_activities \
             WHERE ",
            $($rows)*,
            "AND scheduled_at <= NOW() \
               AND NOT (harvest_task_queue.queue_name = ANY(paused_queues.names)) ",
            $($extra)*,
            claim_candidate_gates_sql!($counts)
        )
    };
}

/// The running count per concurrency key, for the keys in `$keys`.
///
/// The full scan reads this form. Its keys are the due keys of the whole
/// backlog, so they can be many. One pass over the running rows then can
/// cost less than one probe per key. The planner picks between the two by
/// its estimates. The window reads `claim_window_running_counts_sql!`.
macro_rules! claim_running_counts_sql {
    ($name:literal, $keys:literal) => {
        concat!(
            $name,
            " AS MATERIALIZED ( \
             SELECT t.concurrency_key, t.task_type, COUNT(*) AS running_count \
             FROM harvest_task_queue t \
             WHERE t.state = 'RUNNING' \
               AND t.worker_id IS NOT NULL \
               AND t.concurrency_key IN (SELECT concurrency_key FROM ",
            $keys,
            ") \
             GROUP BY t.concurrency_key, t.task_type \
         )"
        )
    };
}

/// The running count per concurrency key and task type, for the keys of a
/// window in `$keys`.
///
/// Each distinct key gets one probe of
/// `harvest_task_queue_concurrency_key_running`. So the count reads the
/// running rows of the window keys only. A window holds few keys, so a probe
/// per key always costs little. The form of `claim_running_counts_sql!` let
/// the planner read every `RUNNING` row instead. On the measured fixture,
/// that cost about 1,000 buffers per keyed claim.
///
/// Postgres does not pull up a subquery with an aggregate or a `DISTINCT`.
/// So the plan stays one probe per key, whatever the estimates. The probe
/// groups by task type, so a key with two task types costs one probe. The
/// `GROUP BY` gives one row per pair, and only for a pair with running rows.
/// The gate reads a missing pair as 0 with `COALESCE(..., 0)`.
/// `docs/performance-keyed-claim-running-counts.md` has the measurements.
macro_rules! claim_window_running_counts_sql {
    ($name:literal, $keys:literal) => {
        concat!(
            $name,
            " AS MATERIALIZED ( \
             SELECT k.concurrency_key, c.task_type, c.running_count \
             FROM (SELECT DISTINCT concurrency_key FROM ",
            $keys,
            ") k \
             CROSS JOIN LATERAL ( \
                 SELECT t.task_type, COUNT(*) AS running_count \
                 FROM harvest_task_queue t \
                 WHERE t.concurrency_key = k.concurrency_key \
                   AND t.state = 'RUNNING' \
                   AND t.worker_id IS NOT NULL \
                 GROUP BY t.task_type \
             ) c \
         )"
        )
    };
}

/// The CTEs that every claim form starts with.
macro_rules! claim_leading_ctes_sql {
    () => {
        concat!(
            "WITH worker_info AS ( \
             SELECT COALESCE((SELECT labels FROM harvest_workers WHERE worker_id = $1), '{}'::jsonb) AS labels \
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
         concurrency_pending_keys AS MATERIALIZED ( \
             SELECT DISTINCT concurrency_key, task_type \
             FROM harvest_task_queue \
             WHERE queue_name = ANY($2) \
               AND state = 'PENDING' \
               AND scheduled_at <= NOW() \
               AND concurrency_key IS NOT NULL \
               AND concurrency_cap IS NOT NULL \
         ), ",
            claim_running_counts_sql!("concurrency_running_counts", "concurrency_pending_keys"),
            ", ",
            expired_runs_cte_sql!(),
            ", "
        )
    };
}

/// The result columns of the claim query, one per [`TaskQueueItem`] field
/// (issue #1971).
///
/// The default claim reuses one prepared statement per connection. If the
/// result followed the table, a migration that adds a column would change
/// the result type. Postgres then fails the cached statement with "cached
/// plan must not change result type". A fixed list keeps the result type.
/// `claim_result_columns_match_the_task_queue_item_fields` pins the list.
macro_rules! claim_result_columns_sql {
    () => {
        "claimed.id, claimed.queue_name, claimed.task_type, \
             claimed.workflow_exec_id, claimed.activity_name, claimed.activity_id, \
             claimed.input, claimed.state, claimed.priority, claimed.worker_id, \
             claimed.attempt, claimed.max_attempts, claimed.scheduled_at, \
             claimed.started_at, claimed.completed_at, claimed.last_heartbeat_at, \
             claimed.heartbeat_details, claimed.heartbeat_timeout, \
             claimed.start_to_close, claimed.schedule_to_start, \
             claimed.retry_policy, claimed.output, claimed.error, \
             claimed.sticky_worker_id, claimed.sticky_until, \
             claimed.sticky_timeout, claimed.trace_context, \
             claimed.concurrency_key, claimed.concurrency_cap, \
             claimed.required_build_id, claimed.rate_limit_key, \
             claimed.crash_strikes, claimed.schedule_to_close_at, \
             claimed.required_capabilities, claimed.context_headers, \
             claimed.created_at, claimed.wake_requested, claimed.session_id, \
             claimed.capability_misses, claimed.capability_miss_workers, \
             claimed.capability_miss_handler, claimed.timer_fires_at, \
             claimed.handler_started_attempt, claimed.timed_out_claims, \
             claimed.handler_started_at, claimed.new_start, \
             claimed.fairness_key"
    };
}

/// The CTEs after `candidate`: the deadline re-check, the debit and the
/// claim itself.
macro_rules! claim_trailing_ctes_sql {
    () => {
        concat!(
            fresh_run_deadline_ctes_sql!(),
            ", \
        rate_limit_debit AS ( \
            UPDATE harvest_rate_limit_buckets b \
            SET tokens = ",
            rate_limit_available_sql!(),
            " - 1.0, \
                last_refilled_at = NOW() \
            FROM candidate \
            WHERE b.key = candidate.rate_limit_key \
              AND NOT (candidate.activity_name = ANY($5)) \
              AND NOT (SELECT expired FROM run_expired_now) \
              AND ",
            rate_limit_available_sql!(),
            " >= 1.0 \
            RETURNING b.key AS debited_key \
        ), \
        claimed AS ( \
            UPDATE harvest_task_queue \
            SET state = 'RUNNING', worker_id = $1, started_at = NOW(), attempt = attempt + 1, \
                wake_requested = FALSE \
            FROM candidate \
            WHERE harvest_task_queue.id = candidate.id \
              AND ( \
                  candidate.concurrency_key IS NULL \
                  OR ( \
                      pg_try_advisory_xact_lock(hashtext(candidate.concurrency_key)::bigint) \
                      AND ( \
                          candidate.concurrency_cap IS NULL \
                          OR ( \
                              SELECT COUNT(*) FROM harvest_task_queue recheck \
                              WHERE recheck.concurrency_key = candidate.concurrency_key \
                                AND recheck.task_type = candidate.task_type \
                                AND recheck.state = 'RUNNING' \
                                AND recheck.worker_id IS NOT NULL \
                          ) < candidate.concurrency_cap \
                      ) \
                  ) \
              ) \
              AND ( \
                  candidate.rate_limit_key IS NULL \
                  OR candidate.activity_name = ANY($5) \
                  OR EXISTS (SELECT 1 FROM rate_limit_debit WHERE debited_key = candidate.rate_limit_key) \
              ) \
              AND NOT (SELECT expired FROM run_expired_now) \
            RETURNING harvest_task_queue.* \
        ) \
        SELECT ",
            claim_result_columns_sql!(),
            " FROM claimed"
        )
    };
}

/// The bounded window of the default claim (issue #1971).
///
/// `seek_heads` reads up to [`CLAIM_SEEK_WINDOW`] rows from each head. Each
/// polled queue has four heads: one per task type, for continuations and
/// for new starts. Each queue head is one ordered range of
/// `idx_harvest_tq_claim_seek`, so a claim for one kind never reads the
/// other kind. The pin head reads every live pin of this worker through
/// `idx_harvest_tq_sticky_poll` and keeps the best rows. Each head scan
/// applies the row-local gates of `claim_head_gates_sql!`, so a row that
/// this claim cannot take does not use a window slot.
///
/// The pin head reads its pins in the key order of
/// `idx_harvest_tq_sticky_poll`, inside a subquery that `OFFSET 0` keeps
/// apart. The worker test is a range, so `sticky_worker_id` stays in that
/// order. Only that index leads with the column, so only it gives the order
/// without a sort. The claim turns sorts off, so the planner cannot pick a
/// scan of another partial index instead (issue #2547). The outer sort then
/// keeps the best rows, as before. See `claim_queue_head_scan_sql!` for the
/// same argument on the queue heads.
///
/// Inside one queue head the due time follows `scheduled_at`. So each head
/// is in claim order, `priority DESC, due ASC`. A row outside a head sorts at
/// or after the last row of that head. `seek_bounds` keeps that last row for
/// each full head. A head that is not full holds every due row it covers.
///
/// Priority ageing reorders rows at claim time, so the window cannot serve it.
/// With `$4 > 0` the window is empty and the full scan runs.
///
/// The guard compares `priority` and the due time. Both are `NOT NULL`
/// (`priority`, `scheduled_at`, `new_start` and `attempt`), so a comparison
/// is never NULL. The head order and the window key copy the sort terms of
/// `claim_order_by_sql!` without ageing. A new sort term there needs a head
/// for it here, or the guard stops being exact.
///
/// Each window row carries its claim key and concurrency columns. The column
/// names start with `seek_`, so they never shadow a table column in a gate.
/// `seek_running_counts` counts `RUNNING` rows for the window keys only. The
/// backlog-wide count CTEs then run only with the full scan.
macro_rules! claim_seek_ctes_sql {
    () => {
        concat!(
            "seek_heads AS MATERIALIZED ( \
             SELECT h.seek_id, h.seek_ctid, h.seek_rank, h.seek_priority, h.seek_due, \
                    h.seek_pinned, \
                    h.seek_concurrency_key, h.seek_concurrency_cap, h.seek_task_type, \
                    h.head_queue, h.head_kind, h.head_new_start, \
                    row_number() OVER ( \
                        PARTITION BY h.head_queue, h.head_kind, h.head_new_start \
                        ORDER BY h.seek_priority DESC, h.seek_due ASC \
                    ) AS seek_rn \
             FROM ( \
                 SELECT s.*, FALSE AS seek_pinned, q.name AS head_queue, \
                        k.head_kind, k.new_start_head AS head_new_start \
                 FROM (SELECT DISTINCT name FROM unnest($2::text[]) AS u(name)) AS q \
                 CROSS JOIN paused_queues \
                 CROSS JOIN paused_activities \
                 CROSS JOIN (VALUES ('workflow', FALSE), ('workflow', TRUE), \
                                    ('activity', FALSE), ('activity', TRUE)) \
                     AS k(head_kind, new_start_head) \
                 CROSS JOIN LATERAL ( ",
            claim_queue_head_scan_sql!(
                "q.name",
                "k.head_kind",
                "k.new_start_head",
                [claim_seek_window_sql!()]
            ),
            ") s \
                 WHERE NOT (q.name = ANY(paused_queues.names)) \
                 UNION ALL \
                 SELECT p.*, TRUE, NULL, NULL, NULL \
                 FROM paused_queues \
                 CROSS JOIN paused_activities \
                 CROSS JOIN LATERAL ( \
                     SELECT * FROM ( \
                     SELECT ",
            claim_seek_row_sql!(),
            " \
                     FROM harvest_task_queue \
                     WHERE sticky_worker_id >= $1 AND sticky_worker_id <= $1 \
                       AND harvest_task_queue.state = 'PENDING' \
                       AND queue_name = ANY($2) \
                       AND sticky_until > NOW() \
                       AND scheduled_at <= NOW() \
                       AND NOT (queue_name = ANY(paused_queues.names)) ",
            claim_head_gates_sql!(),
            "ORDER BY sticky_worker_id, queue_name, priority DESC, scheduled_at OFFSET 0 \
                     ) pins \
                     ORDER BY seek_priority DESC, seek_due ASC \
                     LIMIT ",
            claim_seek_window_sql!(),
            " \
                 ) p \
             ) h \
             WHERE $4::BIGINT IS NULL OR $4::BIGINT <= 0 \
         ), \
         seek_bounds AS MATERIALIZED ( \
             SELECT seek_pinned AS bound_pinned, seek_priority AS bound_priority, \
                    seek_due AS bound_due, head_queue AS bound_queue, \
                    head_kind AS bound_kind, head_new_start AS bound_new_start \
             FROM seek_heads \
             WHERE seek_rn = ",
            claim_seek_window_sql!(),
            " \
         ), \
         seek_pending_keys AS MATERIALIZED ( \
             SELECT DISTINCT seek_concurrency_key AS concurrency_key, seek_task_type AS task_type \
             FROM seek_heads \
             WHERE seek_concurrency_key IS NOT NULL \
               AND seek_concurrency_cap IS NOT NULL \
         ), ",
            claim_window_running_counts_sql!("seek_running_counts", "seek_pending_keys"),
            ", "
        )
    };
}

/// The columns of one window row, read from the table row in a head scan.
///
/// The rank and the due time are the claim key expressions of
/// `claim_order_by_sql!`, without ageing. `seek_ctid` names the tuple that
/// the head scan read. The candidate scans read the row again by it (issue
/// #2547).
macro_rules! claim_seek_row_sql {
    () => {
        concat!(
            "id AS seek_id, ctid AS seek_ctid, \
             CASE WHEN sticky_worker_id = $1 AND sticky_until > NOW() THEN 1 ELSE 0 END AS seek_rank, \
             priority AS seek_priority, ",
            claim_order_due_sql!(),
            " AS seek_due, \
             concurrency_key AS seek_concurrency_key, \
             concurrency_cap AS seek_concurrency_cap, \
             task_type AS seek_task_type"
        )
    };
}

/// One ordered head scan of `idx_harvest_tq_claim_seek` (issues #1971,
/// #2420).
///
/// `$queue`, `$kind` and `$new_start` name the head. `$limit` is the number
/// of rows to read. The window and the deep window both read their queue
/// heads through this text. So each head is a prefix of its head in claim
/// order.
///
/// The new-start test is a range, `>=` and `<=`, not an equality. Both
/// columns are `NOT NULL`, so the rows are the same. An equality makes a
/// column constant, so the planner drops it from the sort. Then
/// `idx_harvest_tq_poll` also gives the head order without a sort. It reads
/// every row of the queue, because it filters the kind and the new-start
/// flag. A range keeps the new-start flag in the sort. Only
/// `idx_harvest_tq_claim_seek` holds that column after the queue and the
/// kind. So with sorts off, it is the one plan left (issue #2547).
macro_rules! claim_queue_head_scan_sql {
    ($queue:literal, $kind:literal, $new_start:literal, [$($limit:tt)*]) => {
        concat!(
            "SELECT ",
            claim_seek_row_sql!(),
            " \
             FROM harvest_task_queue \
             WHERE queue_name = ",
            $queue,
            " AND task_type = ",
            $kind,
            " AND state = 'PENDING' \
               AND (new_start AND attempt = 0) >= ",
            $new_start,
            " AND (new_start AND attempt = 0) <= ",
            $new_start,
            " AND scheduled_at <= NOW() ",
            claim_head_gates_sql!(),
            "ORDER BY (new_start AND attempt = 0), priority DESC, scheduled_at ASC \
             LIMIT ",
            $($limit)*,
            " "
        )
    };
}

/// The deep window of the default claim (issue #2420).
///
/// A peer claim holds its row lock until it commits. The head scans are
/// plain reads, so they still return that row. With enough claims in flight
/// on one head, every window row of the head is locked. The window then has
/// no candidate, and the head is full. Before issue #2420 the full scan ran.
/// A slow claim keeps more claims in flight, so that cost fed itself.
///
/// The deep window runs only when `seek_candidate` is empty. It has these
/// CTEs:
///
/// - `seek_held` holds the guarded window rows that pass every claim gate.
///   It takes no lock. `seek_candidate` passed each of them because a peer
///   holds it or has just claimed it. A row that a gate rejects is never in
///   it, so a blocked head does not start the deep window.
/// - `seek_contended` names the queue head of each held row.
/// - `seek_deep_rows` reads up to [`CLAIM_DEEP_SEEK_WINDOW`] rows from each
///   such head, with the same head scan as the window.
/// - `seek_deep_window` is the window plus the deep rows.
/// - `seek_deep_bounds` keeps the bound of each head that was not read
///   again, and the last row of each full deep head.
///
/// Each head in the deep window is a prefix of its head in claim order. Each
/// bound is the last row of a cut prefix. So the guard of the window holds
/// for the deep window too. `seek_deep_running_counts` counts the keys of
/// the deep window, so the concurrency gate stays exact.
macro_rules! claim_deep_seek_ctes_sql {
    () => {
        concat!(
            "seek_held AS MATERIALIZED ( ",
            claim_candidate_rows_sql!(
                "seek_running_counts",
                [claim_seek_rows_sql!()],
                [
                    claim_seek_guard_sql!("seek_heads", "seek_bounds"),
                    "AND NOT EXISTS (SELECT 1 FROM seek_candidate) "
                ]
            ),
            "), \
         seek_contended AS MATERIALIZED ( \
             SELECT DISTINCT w.head_queue, w.head_kind, w.head_new_start \
             FROM seek_heads w \
             JOIN seek_held x ON x.id = w.seek_id \
             WHERE w.head_queue IS NOT NULL \
         ), \
         seek_deep_rows AS MATERIALIZED ( \
             SELECT d.*, \
                    row_number() OVER ( \
                        PARTITION BY c.head_queue, c.head_kind, c.head_new_start \
                        ORDER BY d.seek_priority DESC, d.seek_due ASC \
                    ) AS seek_rn \
             FROM seek_contended c \
             CROSS JOIN paused_activities \
             CROSS JOIN LATERAL ( ",
            claim_queue_head_scan_sql!(
                "c.head_queue",
                "c.head_kind",
                "c.head_new_start",
                [claim_deep_seek_window_sql!()]
            ),
            ") d \
         ), \
         seek_deep_window AS MATERIALIZED ( \
             SELECT seek_id, seek_ctid, seek_rank, seek_priority, seek_due, \
                    seek_concurrency_key, seek_concurrency_cap, seek_task_type \
             FROM seek_heads \
             UNION ALL \
             SELECT seek_id, seek_ctid, seek_rank, seek_priority, seek_due, \
                    seek_concurrency_key, seek_concurrency_cap, seek_task_type \
             FROM seek_deep_rows \
         ), \
         seek_deep_bounds AS MATERIALIZED ( \
             SELECT b.bound_pinned, b.bound_priority, b.bound_due \
             FROM seek_bounds b \
             WHERE NOT EXISTS ( \
                 SELECT 1 FROM seek_contended c \
                 WHERE c.head_queue = b.bound_queue \
                   AND c.head_kind = b.bound_kind \
                   AND c.head_new_start = b.bound_new_start \
             ) \
             UNION ALL \
             SELECT FALSE, seek_priority, seek_due \
             FROM seek_deep_rows \
             WHERE seek_rn = ",
            claim_deep_seek_window_sql!(),
            " \
         ), \
         seek_deep_pending_keys AS MATERIALIZED ( \
             SELECT DISTINCT seek_concurrency_key AS concurrency_key, seek_task_type AS task_type \
             FROM seek_deep_window \
             WHERE seek_concurrency_key IS NOT NULL \
               AND seek_concurrency_cap IS NOT NULL \
         ), ",
            claim_window_running_counts_sql!("seek_deep_running_counts", "seek_deep_pending_keys"),
            ", "
        )
    };
}

/// The gate on the deep window scan (issue #2420).
///
/// The deep scan runs only when the window found no candidate and a peer
/// holds a window row. Postgres plans this as a one-time filter.
macro_rules! claim_deep_seek_gate_sql {
    () => {
        "AND NOT EXISTS (SELECT 1 FROM seek_candidate) \
               AND EXISTS (SELECT 1 FROM seek_contended) "
    };
}

/// The row source of the window candidate scan (issue #1971).
///
/// The array holds the window rows that pass the guard. A window row may be
/// the candidate only when no row outside the window can sort before it. A
/// row pinned to this worker outranks every other row, but a full pin head
/// bounds it. Any other row must sort at or before the last row of each full
/// head.
///
/// `$rows` names the window CTE and `$bounds` its bounds. The deep window
/// passes its own pair (issue #2420).
///
/// The candidate scan reads the table rows by `ctid` through the array: a
/// TID scan. See `claim_seek_rows_sql!` for why.
macro_rules! claim_seek_guard_sql {
    ($rows:literal, $bounds:literal) => {
        concat!(
            "AND harvest_task_queue.ctid = ANY(ARRAY( \
                   SELECT w.seek_ctid FROM ",
            $rows,
            " w \
                   WHERE NOT EXISTS (SELECT 1 FROM ",
            $bounds,
            " b WHERE \
                       (b.bound_pinned OR w.seek_rank = 0) \
                       AND ( \
                           (b.bound_pinned AND w.seek_rank = 0) \
                           OR w.seek_priority < b.bound_priority \
                           OR (w.seek_priority = b.bound_priority \
                               AND w.seek_due > b.bound_due) \
                       ) \
                   ) \
               )) "
        )
    };
}

/// The state test of the window candidate scan (issues #1971, #2547).
///
/// The scan must read its rows by `ctid`, with a TID scan. Any other plan
/// reads the whole backlog. Before issue #2547 the scan read its rows by
/// primary key. With stale statistics the planner picked other plans:
///
/// - A partial index that holds `id`, such as `idx_harvest_tq_live_created`:
///   a full index scan with the id test, 17K buffers.
/// - A join to the window ids, with the table on the outer side: 30K buffers.
///
/// So the test gives the planner no partial index:
///
/// - No queue test. The head scans read the polled queues only. No code
///   changes the queue of a row, so a row lock cannot move it to another
///   queue. A queue test also let Postgres 16 run
///   `idx_harvest_tq_coverage_sample` once per pair of queue and id: 27K
///   buffers at 64 queues.
/// - The state test compares with a scalar subquery. Postgres cannot prove
///   `state = 'PENDING'` from it, so no partial index on `PENDING` rows
///   matches. The row lock still rechecks the state.
///
/// The other row tests prove none of the partial-index predicates that do
/// not test the state. Only a TID scan and a scan of the whole table
/// remain. A TID scan reads the heap page of each window row and no index
/// page. A primary-key probe also walks the index from its root. On the e2e
/// bench a primary-key probe cost about 4.2 buffers per row. On the claim
/// fixture a TID probe costs about 1.
///
/// The `ctid` comes from a head scan of the same statement, so both read
/// one snapshot. That snapshot sees the tuple, so neither page pruning nor
/// `VACUUM` can remove it. So the `ctid` names the same row.
/// `harvest_task_queue` is not partitioned, so a `ctid` is unique in it.
///
/// A peer can commit an update to a window row after the snapshot and
/// before the row lock. The lock then rechecks the newest version, which
/// has a new `ctid`. Postgres 13.23, 14.20, 15.15, 16.11, 17.7 and later
/// then skip the row. Older releases recheck every other gate on the new
/// version, as a primary-key probe does. Both outcomes are safe.
///
/// A skip acts like a `SKIP LOCKED` skip. The claim takes the next row, or
/// it returns no task when the head holds no other row. The claim keeps
/// its lock on the skipped row until its transaction ends. A later poll
/// reads the new version.
macro_rules! claim_seek_rows_sql {
    () => {
        "harvest_task_queue.state = (SELECT 'PENDING'::text) "
    };
}

/// The gate on the full scan (issue #1971).
///
/// The full scan runs only when the window and the deep window found no
/// candidate. A bound must also remain, or ageing must be on. Without a
/// held head, the bounds are `seek_bounds`. With a held head, they are
/// `seek_deep_bounds` (issue #2420). A held head that the deep window
/// reads to its end leaves no bound, so the deep window proves that no row
/// is free. Postgres plans this as a one-time filter, so otherwise the
/// scan never runs.
macro_rules! claim_full_scan_fallback_sql {
    () => {
        "AND NOT EXISTS (SELECT 1 FROM seek_candidate) \
               AND NOT EXISTS (SELECT 1 FROM seek_deep_candidate) \
               AND (EXISTS (SELECT 1 FROM seek_bounds) \
                   AND (NOT EXISTS (SELECT 1 FROM seek_contended) \
                        OR EXISTS (SELECT 1 FROM seek_deep_bounds)) \
               OR ($4::BIGINT IS NOT NULL AND $4::BIGINT > 0)) "
    };
}

// NOTE (issue #619 / Ledger perf pass, buffers -98% @10k): this replaced the
// per-row correlated `NOT EXISTS` of the queue-pause exclusion. That text was
// embedded verbatim and drift-locked literally to
// `queue_pause::queue_pause_anti_join("harvest_task_queue")`.
// Measurement (docs/performance.md) showed the planner re-probing
// `harvest_queue_pauses` once per *candidate row* on its sort toward
// `LIMIT 1`. It was not once per claim, as the module doc for issue #619
// assumes. Those probes were ~99% of the buffer touches of this query at a
// 10k-row backlog. `paused_queues` below pre-filters the `$2`-bounded pause
// table into one small array in a `MATERIALIZED` CTE. That CTE runs once, not
// once per row. The per-row check is then a plain array-membership test with
// identical semantics. A queue leaves `candidate` iff it has an active pause
// row, as before. On purpose, this is no longer textually drift-locked to
// `queue_pause::queue_pause_anti_join`.
// `claim_query_excludes_every_paused_queue_via_a_prefiltered_array` below
// holds its shape instead.
// `tests/queue_pause_tests.rs::claim_query_excludes_paused_queues_end_to_end`
// is the DB-backed equivalence proof.
//
// NOTE (issue #247 / Ledger perf pass, buffers -96.9% idle / -98.4% under
// contention @10k): this rewrote the candidate-side concurrency gate. The
// per-gate cost table of `docs/performance.md` flagged `concurrency_key` as
// "the one genuinely expensive predicate on the claim path". It cost +644%
// even with contention deliberately minimised, under a cap high enough to
// never block.
// The old gate was a per-row correlated `SELECT COUNT(*) FROM harvest_task_queue inner_q WHERE
// inner_q.concurrency_key = harvest_task_queue.concurrency_key AND
// inner_q.task_type = harvest_task_queue.task_type AND inner_q.state =
// 'RUNNING' AND inner_q.worker_id IS NOT NULL`. It ran once per candidate
// row that the sort walks. That is the `loops=N` shape the queue-pause fix
// above closed. Its cost also grew with the RUNNING population that shares
// the key of the row, since `COUNT(*)` cannot short-circuit.
//
// `concurrency_pending_keys` below narrows to the `(concurrency_key,
// task_type)` pairs of the currently due PENDING rows of this queue set. Its
// `scheduled_at <= NOW()` mirrors the filter of `candidate`. So the
// aggregate never pays for a key whose only PENDING rows are in the future,
// which `candidate` can never select. A queue with a large future-dated
// backfill beside a few due rows must not scan and dedupe the whole backfill
// on every claim. `concurrency_running_counts` aggregates the RUNNING
// population for exactly those pairs into one `MATERIALIZED` lookup table.
// It runs once per claim, not once per row.
//
// The per-row check becomes `COALESCE(single-row lookup, 0) < cap`. Its
// semantics are identical to the original `COUNT(*) < cap`.
// `COALESCE(..., 0)` reproduces the implicit zero of the correlated subquery
// for a key with no RUNNING rows. `concurrency_running_counts` never
// materializes a zero-count row, because `GROUP BY` emits only groups that
// exist.
//
// The `claimed` CTE has its own recheck under `pg_try_advisory_xact_lock`.
// It runs the same correlated subquery on the one candidate only. It is not
// rewritten, on purpose. It runs at most once per claim, so it carries none
// of the cost this fix addresses. It still reads the snapshot of the claim
// statement, which predates the lock. `release_claim_if_over_cap` repeats
// the count after the claim, in a fresh snapshot, so the cap holds through
// commit. `claim_query_concurrency_gate_matches_the_authoritative_recheck`
// below holds the shape of this pre-filter.
// `tests/integration/concurrency_key_tests.rs` is the DB-backed correctness
// proof. It is the suite of issue #247, which this rewrite left unmodified.
/// The task-claim query — extracted as a `const fn` (mirroring the
/// `timeout.rs` `*_query()` convention) so its eligibility predicate is
/// shape-testable without a database.
///
/// # Seek window (issue #1971)
///
/// The query has three candidate scans. `seek_candidate` reads the rows of
/// a bounded window from the head of each queue. `seek_deep_candidate` reads
/// deeper into each head that peer claims hold (issue #2420).
/// `legacy_candidate` is the full scan. Each scan runs only when the scans
/// before it found no row. The full scan runs only when the windows cannot
/// prove their pick. See `claim_seek_ctes_sql!`, `claim_deep_seek_ctes_sql!`,
/// `claim_seek_guard_sql!` and `claim_full_scan_fallback_sql!`. All three
/// scans come from `claim_candidate_scan_sql!`, so they apply the same gates
/// and the same sort. So the claim picks the same row as one full scan
/// would. Its cost no longer grows with the backlog when a window decides.
/// `docs/performance.md` has the measurements.
///
/// Binds: `$1` worker id, `$2` queue names, `$3` worker build id,
/// `$4` priority-aging seconds, `$5` circuit-breaker-tracked activities,
/// `$6` ineligible activities. The queue-pause exclusion (issue #619) needs no
/// new bind. It reuses `$2`: `paused_queues` pre-filters `harvest_queue_pauses`
/// once to the polled queues of the worker. It does not probe the table once
/// per candidate row. The `NOTE` above `claim_task_query` says why.
/// That `$2` bound also caps `paused_queues`' array width at the worker's own
/// polled-queue count, typically single digits. A fleet-wide operator pause
/// of many queues does not widen it for a typical worker — see issue #1215.
///
/// The per-activity-type pause (issue #807) needs no bind either. Unlike
/// `paused_queues`, it has no natural bound to pre-filter by. The polled
/// queues of a worker say nothing about which activity types are held. So
/// `paused_activities` reads the whole table. It is `MATERIALIZED` for the
/// same reason as `paused_queues`: it runs once per claim, never once per
/// candidate row.
///
/// **That unbounded width has a measured cost, not only a theoretical one.**
/// Issue #1215 found the claim sort spills to disk once
/// `harvest_activity_pauses` holds around 20 rows, at a 10 000-row backlog.
/// That is far below the few-hundred-thousand-row depth issue #1177's own
/// locked-scenario reproduction needed to trigger the same spill against an
/// empty pause table. Pausing that many activity types during one incident
/// is a realistic operator action, not an edge case. See
/// `docs/performance.md`'s Known limitations section for the measured
/// comparison against `paused_queues`. That page explains why no
/// query-shape fix is proposed here. Since issue #1971 the seek window
/// sorts only window rows, so the spill does not occur when it decides.
///
/// **Both activity-name gates (`$6` and `paused_activities`) are guarded by
/// `task_type != 'activity' OR activity_name IS NULL` and this is load-bearing,
/// not defensive noise.** `activity_name` is `NULL` for workflow tasks, and in
/// SQL `NULL = ANY(array)` is `NULL` — so `NOT (activity_name = ANY(...))` is
/// `NULL`, which is not `TRUE`, which excludes the row. Without the guard,
/// one paused activity silently stops the claim of every *workflow* task in
/// the fleet. A surgical containment control then causes a total
/// orchestration outage. Pinned by
/// `claim_query_activity_pause_gate_never_holds_workflow_tasks`.
///
/// The per-key concurrency gate (issue #247) needs no new bind either.
/// `concurrency_pending_keys` and `concurrency_running_counts` derive their
/// bound from columns already on `harvest_task_queue`. The `NOTE` above
/// `claim_task_query` says why this was rewritten and what it replaced.
/// Both are `MATERIALIZED` for the same "evaluated once per claim" reason as
/// `paused_queues`/`paused_activities`. `concurrency_running_counts` is
/// scoped to `WHERE t.concurrency_key IN (SELECT ... FROM
/// concurrency_pending_keys)` on purpose. It does not aggregate the whole
/// RUNNING population. A deployment can have many more distinct
/// `concurrency_key` values with RUNNING work than the current PENDING
/// backlog of this queue set touches. The aggregate must not pay for keys
/// this claim attempt cannot select.
// The body is one SQL statement, built with `concat!`. The line count is the
// query's, not control flow's. `claim_task` carried the same allow before this
// query was extracted for shape-testing.
#[allow(clippy::too_many_lines)]
#[must_use]
pub const fn claim_task_query() -> &'static str {
    concat!(
        claim_leading_ctes_sql!(),
        claim_seek_ctes_sql!(),
        claim_candidate_scan_sql!(
            "seek_candidate",
            "seek_running_counts",
            [claim_seek_rows_sql!()],
            [claim_seek_guard_sql!("seek_heads", "seek_bounds")]
        ),
        ", ",
        claim_deep_seek_ctes_sql!(),
        claim_candidate_scan_sql!(
            "seek_deep_candidate",
            "seek_deep_running_counts",
            [claim_seek_rows_sql!()],
            [
                claim_seek_guard_sql!("seek_deep_window", "seek_deep_bounds"),
                claim_deep_seek_gate_sql!()
            ]
        ),
        ", ",
        claim_candidate_scan_sql!(
            "legacy_candidate",
            "concurrency_running_counts",
            ["queue_name = ANY($2) AND state = 'PENDING' "],
            [claim_full_scan_fallback_sql!()]
        ),
        ", candidate AS ( SELECT * FROM seek_candidate \
         UNION ALL SELECT * FROM seek_deep_candidate \
         UNION ALL SELECT * FROM legacy_candidate ), ",
        claim_trailing_ctes_sql!()
    )
}

/// The claim query without the seek window: one full candidate scan.
///
/// The by-id claim (issue #1312) names one row, so a window cannot help it.
/// It splices its predicate into this form.
pub(super) const fn claim_task_full_scan_query() -> &'static str {
    concat!(
        claim_leading_ctes_sql!(),
        claim_candidate_scan_sql!(
            "candidate",
            "concurrency_running_counts",
            ["queue_name = ANY($2) AND state = 'PENDING' "],
            [""]
        ),
        ", ",
        claim_trailing_ctes_sql!()
    )
}

/// The text of [`CLAIM_PLAN_SETTINGS_SQL`], as a literal for `concat!`.
macro_rules! claim_plan_settings_sql {
    () => {
        "SET LOCAL jit = off; \
         SET LOCAL plan_cache_mode = force_generic_plan; \
         SET LOCAL enable_bitmapscan = off; \
         SET LOCAL enable_sort = off"
    };
}

/// The text of [`CLAIM_AGEING_PLAN_SETTINGS_SQL`], as a literal for `concat!`.
macro_rules! claim_ageing_plan_settings_sql {
    () => {
        "SET LOCAL jit = off; SET LOCAL plan_cache_mode = force_generic_plan"
    };
}

/// The planner settings for the rest of the claim transaction (issue #1971).
///
/// **JIT off.** The claim plan holds three candidate scans. Postgres adds the
/// estimated cost of the full scan to the plan, even when its one-time
/// filter skips it. At a deep backlog that estimate passes
/// `jit_above_cost`. JIT then compiles about 330 functions on every claim,
/// for a statement that runs in about 2 ms. With 8 claimers that cut
/// throughput at 10K pending rows from 127 to 1.6 claims per second.
///
/// **Generic plan.** [`CachedClaimQuery`] keeps one prepared statement per
/// connection. A custom plan costs about 6 ms of planning on each claim. On
/// a small backlog that is more than the claim costs to run. Postgres may
/// keep a custom plan anyway,
/// because it compares estimated costs, not planning time. The generic plan
/// has the same shape: bounded head scans, a TID lookup and a gated full
/// scan. An `ANALYZE` of the table invalidates it.
///
/// **No bitmap scans.** A head scan must read the index in claim order and
/// stop at the window. A bitmap scan reads every due row of the head and
/// sorts them. The planner picks it when it estimates a head below the
/// window size. A generic plan, skewed queues or stale statistics all give
/// that estimate. On the issue #1956 fixture, the bitmap form read 2,515
/// buffers at 10K pending rows. With stale statistics it read 11,704. The
/// ordered scan does not depend on the estimate.
///
/// **No sorts that an index can replace (issue #2547).** After a backlog
/// drains, an `ANALYZE` sees no `PENDING` row. The partial indexes keep
/// their pages with a row count of 0. The planner then estimates each head
/// as empty. A head scan that sorts all of `idx_harvest_tq_live_created`
/// then costs less than the ordered scan, and it reads the whole backlog.
/// With sorts off, a head can only use an index that gives its order. Each
/// head scan writes its order so that one index alone gives it. See
/// `claim_queue_head_scan_sql!` and the pin head in `claim_seek_ctes_sql!`.
/// A sort that no index can replace stays, because every plan has it.
/// Examples are the candidate sort on the claim key and the window ranks.
///
/// The full scan reads the whole backlog with or without bitmap scans. A
/// bitmap scan helps it, though: at 100K pending rows with ageing on, it
/// read 16K buffers with bitmap scans and 46K without. Ageing skips the
/// window, so an ageing claim sends [`CLAIM_AGEING_PLAN_SETTINGS_SQL`]
/// instead.
///
/// `SET LOCAL` ends with the transaction, so the session settings of the
/// connection do not change. The settings travel with the claim, as the
/// isolation level does, so they do not depend on the pool configuration.
/// They also cover the post-claim rechecks. Those are short statements on
/// one row, so these settings suit them too. All settings go in one batch.
/// A claim sends that batch with its `BEGIN`, so the settings cost no round
/// trip of their own (issue #2651).
pub const CLAIM_PLAN_SETTINGS_SQL: &str = claim_plan_settings_sql!();

/// The `BEGIN` of a claim transaction (issue #619).
///
/// The level is pinned on the `BEGIN` itself. See the claim transaction for
/// why an inherited level is not enough.
macro_rules! claim_begin_sql {
    () => {
        "BEGIN TRANSACTION ISOLATION LEVEL READ COMMITTED"
    };
}

/// `BEGIN` and [`CLAIM_PLAN_SETTINGS_SQL`] in one batch (issue #2651).
///
/// The settings were a batch of their own, one round trip after the `BEGIN`.
/// Every claim paid it. One batch opens the transaction and sets the
/// planner in one round trip. The statements and their order are the same.
pub const CLAIM_BEGIN_WITH_SETTINGS_SQL: &str =
    concat!(claim_begin_sql!(), "; ", claim_plan_settings_sql!());

/// `BEGIN` and [`CLAIM_AGEING_PLAN_SETTINGS_SQL`] in one batch (issue #2651).
pub const CLAIM_AGEING_BEGIN_WITH_SETTINGS_SQL: &str =
    concat!(claim_begin_sql!(), "; ", claim_ageing_plan_settings_sql!());

/// The planner settings of a claim with priority ageing on (issue #1971).
///
/// Ageing always runs the full scan, which reads faster with bitmap scans.
/// See [`CLAIM_PLAN_SETTINGS_SQL`]. Postgres does not plan a cached
/// statement again when a planner setting changes. So the ageing claim
/// carries [`CLAIM_AGEING_MARKER`], and the connection caches it as a
/// separate statement with its own plan.
pub const CLAIM_AGEING_PLAN_SETTINGS_SQL: &str = claim_ageing_plan_settings_sql!();

/// The comment in front of the ageing claim statement (issue #1971).
///
/// It changes the statement text only, so the ageing claim gets its own
/// cached statement. See [`CLAIM_AGEING_PLAN_SETTINGS_SQL`].
pub const CLAIM_AGEING_MARKER: &str = "/* claim: priority ageing */ ";
