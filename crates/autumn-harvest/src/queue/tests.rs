use super::batched_claim::build_and_capability_eligibility_predicate;
use super::claim::distinct_queues;
use super::claim_sql::claim_task_full_scan_query;
use super::claim_variants::BY_ID_STATE_ANCHOR;
use super::claim_variants::BY_ID_STATE_GUARD;
use super::claim_variants::SEEK_HEAD_ANCHOR;
use super::claim_variants::SEEK_QUEUE_HEADS_ANCHOR;
use super::dr_fence::CachedClaimQuery;
use super::dr_fence::splice_dr_fence;
use super::enqueue_batch::MAX_CHUNK_PAYLOAD_BYTES;
use super::enqueue_batch::NEW_TASK_QUEUE_ITEM_COLUMNS;
use super::enqueue_batch::POSTGRES_MAX_BIND_PARAMS;
use super::enqueue_batch::ROWS_PER_INSERT_CHUNK;
use super::enqueue_batch::compute_chunk_bounds;
use super::enqueue_batch::enqueue_params_payload_bytes;
use super::fairness::FAIR_ORDER_ANCHOR;
use super::owned_claim::OWNER_SESSION_ANCHOR;
use super::owned_claim::OWNER_STICKY_ANCHOR;
use super::park::take_wake_requested_query;
use super::rate_limit::ensure_rate_limit_bucket_sql;
use super::rate_limit::token_accrual_expr;
use super::rate_limit_sweep::idle_rate_limit_bucket_predicates;
use super::rate_limit_sweep::idle_rate_limit_bucket_preview_sql;
use super::rate_limit_sweep::idle_rate_limit_bucket_sweep_sql;
use super::release_claim::release_worker_sticky_pins_query;
use super::requeue::PendingRequeueChangeset;
use super::requeue::StickyRelease;
use super::requeue::finish_workflow_backoff_requeue;
use super::requeue::workflow_backoff_sql;
use super::reschedule::CleanContinuationChangeset;
use super::task_type::IMMEDIATE_SCHEDULE_SKEW_ALLOWANCE;
use super::task_type::delay_secs;
use super::terminal_sweep::terminal_task_predicates;
use super::terminal_sweep::terminal_task_preview_sql;
use super::*;
use crate::error::CapabilityMissPhase;
use crate::models::NewTaskQueueItem;
use crate::models::TaskQueueItem;
use crate::rate_bucket_key::bound_key_component;
use crate::telemetry::TraceContextCarrier;
use diesel::ExpressionMethods;
use diesel::QueryDsl;
use jiff::SignedDuration;
use jiff::Timestamp;
use std::time::Duration as StdDuration;
use uuid::Uuid;

/// An activity result is stored in the column form (issue #2043). A
/// stored-result reference holds no payload, so it stays as it is.
#[test]
fn an_activity_row_output_follows_the_column_switch() {
    let codecs = crate::payload_codec::PayloadCodecs::default();
    let key = crate::aead_codec::DataKey::from_bytes(&[0x31; 32]).expect("key");
    crate::aead_codec::AeadCodec::new("k1", &key)
        .expect("codec")
        .register_with(&codecs)
        .expect("register");
    let result = serde_json::json!({"card": "4111"});

    codecs.set_column_encoding(false);
    assert_eq!(
        activity_row_output(&codecs, &result, false).expect("off"),
        result,
        "with the switch off, the result stays as it is"
    );

    codecs.set_column_encoding(true);
    let stored = activity_row_output(&codecs, &result, false).expect("on");
    assert!(crate::payload_codec::is_codec_envelope(&stored));
    assert_eq!(codecs.decode_column(&stored).expect("decode"), result);

    let reference = serde_json::json!({"blob": "key"});
    assert_eq!(
        activity_row_output(&codecs, &reference, true).expect("reference"),
        reference,
        "a stored-result reference stays clear"
    );
}

/// `EnqueueParams` shares its input with the caller (issue #1733).
#[test]
fn enqueue_params_share_the_input() {
    use crate::shared_json::SharedJson;
    let input = SharedJson::from(serde_json::json!({"k": 1}));
    let p = EnqueueParams::new("q", TaskType::Workflow, input.clone());
    let copy = p.clone();
    assert!(SharedJson::ptr_eq(&copy.input, &input));
    assert!(SharedJson::ptr_eq(&p.input, &input));
    let plain = EnqueueParams::new("q", TaskType::Workflow, serde_json::json!({"k": 1}));
    assert_eq!(plain.input, serde_json::json!({"k": 1}));
}

// ── Issue #811: latest-wins strategy on the concurrency admin read ──────

/// `GET /admin/concurrency` is a `free_form` contract route, so the
/// `contract_regression` cross-check cannot catch a drift in this shape.
/// So this test pins it. A sampler-shaped row has no registry and no
/// attribution, and must serialize byte-identically to the pre-#811 form.
/// An admin-shaped row must carry the strategy an operator reads.
#[test]
fn concurrency_key_stats_serializes_workflows_only_when_populated() {
    let sampler_shaped = ConcurrencyKeyStats {
        key: "tenant-42".to_string(),
        task_type: "workflow".to_string(),
        max_concurrent: 1,
        in_flight: 1,
        pending: 3,
        workflows: Vec::new(),
    };
    let json = serde_json::to_value(&sampler_shaped).expect("serialize");
    assert_eq!(
        json,
        serde_json::json!({
            "key": "tenant-42",
            "task_type": "workflow",
            "max_concurrent": 1,
            "in_flight": 1,
            "pending": 3,
        }),
        "an empty attribution list must be omitted entirely, so the \
         worker-sampler-shaped value is byte-identical to pre-#811"
    );

    let admin_shaped = ConcurrencyKeyStats {
        workflows: vec![
            ConcurrencyWorkflowStrategy {
                workflow_name: "doc_index".to_string(),
                on_conflict: crate::concurrency::ConcurrencyOnConflict::CancelRunning,
                limits: None,
            },
            ConcurrencyWorkflowStrategy {
                workflow_name: "doc_report".to_string(),
                on_conflict: crate::concurrency::ConcurrencyOnConflict::Defer,
                limits: Some(ConcurrencyLimitView {
                    code_limit: 2,
                    override_limit: None,
                    effective_limit: 2,
                }),
            },
        ],
        ..sampler_shaped
    };
    let json = serde_json::to_value(&admin_shaped).expect("serialize");
    assert_eq!(
        json["workflows"],
        serde_json::json!([
            {"workflow_name": "doc_index", "on_conflict": "cancel_running"},
            {
                "workflow_name": "doc_report",
                "on_conflict": "defer",
                "code_limit": 2,
                "override_limit": null,
                "effective_limit": 2,
            },
        ]),
        "the admin read must surface each workflow's effective strategy \
         using the same snake_case wire values the macro attribute accepts"
    );

    // Round-trips, so a client deserializing the admin shape (and an older
    // client deserializing the sampler shape) both work.
    let back: ConcurrencyKeyStats =
        serde_json::from_value(json).expect("admin shape must round-trip");
    assert_eq!(back.workflows.len(), 2);
    let legacy: ConcurrencyKeyStats = serde_json::from_value(serde_json::json!({
        "key": "k",
        "task_type": "activity",
        "max_concurrent": 2,
        "in_flight": 0,
        "pending": 0,
    }))
    .expect("a pre-#811 payload must still deserialize");
    assert_eq!(
        legacy.workflows,
        [] as [crate::queue::ConcurrencyWorkflowStrategy; 0]
    );
}

/// The attribution query must select the same live rows the stats query
/// counts. Otherwise a key can report a workflow with no live task, or
/// omit a workflow that has one. The two are separate `sql_query` strings that can drift, so
/// this test pins the shared predicate textually.
#[test]
fn concurrency_attribution_query_matches_the_stats_row_filter() {
    // Check BOTH sides. A check of only the attribution side passes when
    // the STATS side drifts, which is the drift this guard catches.
    //
    // The attribution query aliases `harvest_task_queue` as `t`, so strip
    // that alias first. The predicates are otherwise character-identical.
    // Fragments, not whole statements, so reformatting does not break the
    // test.
    let stats = CONCURRENCY_STATS_SQL.replace("t.", "");
    let attribution = CONCURRENCY_ATTRIBUTION_SQL.replace("t.", "");
    for fragment in [
        "concurrency_key IS NOT NULL",
        "concurrency_cap IS NOT NULL",
        "queue_name = ANY($1)",
        "(state = 'PENDING' OR (state = 'RUNNING' AND worker_id IS NOT NULL))",
    ] {
        assert!(
            stats.contains(fragment),
            "stats query must contain the shared row-filter fragment `{fragment}`"
        );
        assert!(
            attribution.contains(fragment),
            "attribution query must share the stats row filter fragment `{fragment}`"
        );
    }

    // Both must group by the same key dimensions. The attribution query
    // adds `workflow_name`, so assert the shared prefix, not equality.
    assert!(stats.contains("GROUP BY concurrency_key, task_type"));
    assert!(
        attribution.contains("GROUP BY concurrency_key, task_type, e.workflow_name"),
        "attribution groups by the same (key, task_type) dimensions, plus workflow_name"
    );
}

// ── Issue #774: queue coverage — pending-demand query ───────────────────

/// The query has two `LEFT JOIN LATERAL ... LIMIT N` sample subqueries.
/// Both must stay bound to `QUEUE_COVERAGE_SAMPLE_CAP`, because the const
/// is not interpolated into the literal.
#[test]
fn pending_queue_demand_sql_sample_limits_match_the_cap() {
    let sql = pending_queue_demand_query();
    let needle = format!("LIMIT {QUEUE_COVERAGE_SAMPLE_CAP}");
    assert_eq!(
        sql.matches(&needle).count(),
        2,
        "pending_queue_demand_query() must bound both sample subqueries \
         to exactly QUEUE_COVERAGE_SAMPLE_CAP ({QUEUE_COVERAGE_SAMPLE_CAP}) \
         rows via LIMIT; found {} occurrences of '{needle}' in:\n{sql}",
        sql.matches(&needle).count()
    );
}

/// Regression guard for the unbounded `ARRAY_AGG(...)[1:N]` pattern
/// (issue #774). A `[1:N]` slice bounds only the *returned* array.
/// Postgres still builds the array over every `PENDING` row in the queue.
/// A queue stranded with thousands of tasks is the failure this gate
/// surfaces. So each sample must come from a `LIMIT`-bounded
/// `LEFT JOIN LATERAL` subquery.
#[test]
fn pending_queue_demand_sql_bounds_samples_via_lateral_limit_not_full_array_agg() {
    let sql = pending_queue_demand_query();
    assert!(
        !sql.contains("[1:"),
        "must not slice a full ARRAY_AGG -- use a LIMIT-bounded lateral \
         subquery instead:\n{sql}"
    );
    assert!(
        sql.to_uppercase().contains("LATERAL"),
        "expected LEFT JOIN LATERAL sample subqueries in:\n{sql}"
    );
}

/// The query must filter to `state = 'PENDING'` only — no `claim_task`-style
/// constraint gating (concurrency cap, rate limit, `schedule_to_close`,
/// PAUSED-workflow exclusion). That is deliberate scope: #774 answers "is
/// anyone polling this queue at all", not "is this specific row claimable
/// right now" (owned by #531/#742/#171).
#[test]
fn pending_queue_demand_sql_has_no_claim_eligibility_filtering() {
    let sql = pending_queue_demand_query();
    assert!(sql.contains("state = 'PENDING'"));
    assert!(!sql.contains("schedule_to_close_at"));
    assert!(!sql.contains("concurrency_cap"));
    assert!(!sql.contains("rate_limit"));
    assert!(!sql.contains("PAUSED"));
}

// ── Queue pause: claim gate + its mirrors (issue #619) ──────────────────

/// The hot claim path pre-filters `harvest_queue_pauses` into one small
/// array, `paused_queues`, evaluated once via `MATERIALIZED`. The shared
/// `queue_pause_anti_join` literal made the planner re-probe once per
/// *candidate row*, not once per claim. The `NOTE` above
/// `claim_task_query` and `docs/performance.md` give the measured cost.
///
/// This is therefore a deliberate, evidence-backed exception to "every
/// mirror embeds the shared predicate verbatim". The test pins the new
/// shape, not the old literal. So a future refactor cannot silently go back
/// to the per-row form without this test catching the shape change. A
/// reviewer also sees exactly what invariant replaces the drift-lock.
#[test]
fn claim_query_excludes_every_paused_queue_via_a_prefiltered_array() {
    let sql = claim_task_query();
    assert!(
        sql.contains("paused_queues AS MATERIALIZED"),
        "the pause pre-filter must be forced to materialize once, not be \
         inlined back into a per-row correlated subquery; got:\n{sql}"
    );
    assert!(
        sql.contains(
            "FROM harvest_queue_pauses \
         WHERE queue_name = ANY($2)"
        ),
        "paused_queues must pre-filter to the worker's own polled queues \
         (bounded by $2), not scan the whole pause table; got:\n{sql}"
    );
    assert!(
        sql.contains("NOT (harvest_task_queue.queue_name = ANY(paused_queues.names))"),
        "the per-row check must be a plain array-membership test against \
         the pre-filtered array, not a correlated NOT EXISTS; got:\n{sql}"
    );
    assert!(
        !sql.contains("NOT EXISTS (SELECT 1 FROM harvest_queue_pauses"),
        "the per-row correlated anti-join must be gone entirely; got:\n{sql}"
    );
}

/// Both queries that "mirror every claim-time gate" must mirror the pause
/// gate too. Otherwise a held backlog shows as unmet demand or a stale
/// oldest-pending age, and drives a false alert.
#[test]
fn claim_gate_mirrors_carry_the_queue_pause_predicate() {
    assert!(
        oldest_pending_ages_query().contains(&crate::queue_pause::queue_pause_anti_join(
            "harvest_task_queue"
        )),
        "oldest_pending_ages must mirror the queue-pause gate"
    );
    assert!(
        claimable_pending_demand_query().contains(&crate::queue_pause::queue_pause_anti_join("tq")),
        "claimable_pending_demand_by_queue must mirror the queue-pause gate"
    );
}

/// The stranded-work demand query probes for a `PAUSED` execution with
/// `NOT EXISTS`, as `oldest_pending_ages` does. A `LEFT JOIN` on the
/// executions let the planner pick a nested loop that scans every
/// execution for each pending row. At 100,000 pending rows one call ran
/// for more than 300 s.
#[test]
fn claimable_pending_demand_query_probes_paused_executions_with_not_exists() {
    let sql = claimable_pending_demand_query();
    assert!(
        !sql.contains("JOIN harvest_workflow_executions"),
        "the demand query must not join the executions; got:\n{sql}"
    );
    assert!(
        sql.contains(
            "NOT EXISTS ( SELECT 1 FROM harvest_workflow_executions e \
             WHERE e.id = tq.workflow_exec_id AND e.state = 'PAUSED' )"
        ),
        "the demand query must probe for a PAUSED execution; got:\n{sql}"
    );
}

/// A pause holds *dispatch*: the gate lives in the PENDING-selection
/// predicate, never in the terminal/RUNNING paths, so in-flight work is
/// untouched (AC2).
#[test]
fn queue_pause_gate_appears_once_in_the_claim_candidate_scan() {
    assert_eq!(
        claim_task_query().matches("harvest_queue_pauses").count(),
        1,
        "the pause gate belongs only in the candidate (PENDING) scan"
    );
}

// ── Activity pause: claim gate + its mirrors (issue #807) ───────────────

/// The per-activity pause gate must use the same pre-filtered-array shape
/// the queue gate was rewritten to, never a per-row correlated subquery.
///
/// The `NOTE` above [`claim_task_query`] records the cost of the
/// correlated form: ~99% of buffer touches at a 10k-row backlog. The
/// planner re-probes the pause table once per *candidate row* on the way
/// to `LIMIT 1`. An activity pause runs on the same scan, so the same cost
/// and the same prohibition apply.
#[test]
fn claim_query_excludes_paused_activities_via_a_prefiltered_array() {
    let sql = claim_task_query();
    assert!(
        sql.contains("paused_activities AS MATERIALIZED"),
        "the activity-pause pre-filter must be forced to materialize once, \
         not be inlined back into a per-row correlated subquery; got:\n{sql}"
    );
    assert!(
        sql.contains("FROM harvest_activity_pauses"),
        "paused_activities must read the durable pause table; got:\n{sql}"
    );
    assert!(
        !sql.contains("NOT EXISTS (SELECT 1 FROM harvest_activity_pauses"),
        "the per-row correlated anti-join must never appear on the hot \
         claim path; got:\n{sql}"
    );
}
// ── Cross-region DR fencing (issue #954) ───────────────────────────────

/// The unfenced query is the pre-#954 string, byte for byte.
///
/// The 99% of deployments that never enable DR must not pay for it, and
/// must not have their query plan cache invalidated by it. This pins the
/// "opt-in costs nothing" claim to something CI can check rather than to
/// a promise in a doc comment.
#[test]
fn unfenced_claim_query_never_mentions_the_generation_table() {
    assert!(
        !claim_task_query().contains("harvest_shard_generation"),
        "fencing must be spliced into the FENCED query only"
    );
    assert!(
        !claim_task_query().contains("$7"),
        "the unfenced query still binds exactly $1..$6"
    );
}

/// The fenced query differs from the unfenced one by exactly the splice.
#[test]
fn fenced_claim_query_is_the_base_query_plus_one_fence_cte() {
    let fenced = claim_task_query_fenced();
    assert_eq!(
        fenced.matches("harvest_shard_generation").count(),
        1,
        "exactly one generation probe"
    );
    assert!(
        fenced.contains("unnest($7::int4[], $8::int8[])"),
        "shard ids bind at $7: {fenced}"
    );
    assert!(
        fenced.contains("cardinality($7::int4[])"),
        "every listed shard must match: {fenced}"
    );
    assert_eq!(
        fenced.matches("CROSS JOIN fence").count(),
        4,
        "each gated scan joins the fence once (issues #1971, #2420)"
    );
    assert_eq!(
        claim_task_by_id_query_fenced()
            .matches("CROSS JOIN fence")
            .count(),
        1,
        "the by-id form has one candidate scan"
    );
    // The probe must stay a PLAIN read. A shared row lock would make every
    // claim in the fleet a `MultiXactId` producer on the one-row-per-shard
    // table. The barrier is the ACCESS EXCLUSIVE lock of `bump_generation`,
    // which conflicts with the implicit ACCESS SHARE of this read. See
    // `claim_task_query_fenced`.
    assert!(
        !fenced.contains("FOR SHARE"),
        "the fence probe must not take a row lock: {fenced}"
    );
}

/// Undoing the splice must give back the original query. Then every
/// guarantee proved for `claim_task_query()` (pause gates, build routing,
/// ordering) also holds for the fenced form.
#[test]
fn fenced_claim_query_preserves_every_unfenced_gate() {
    let base = claim_task_query();
    let fenced = claim_task_query_fenced();
    for gate in [
        "required_build_id IS NULL",
        "paused_queues",
        "paused_activities",
        "FOR UPDATE SKIP LOCKED",
        "sticky_worker_id",
        "session_id IS NULL",
    ] {
        assert!(base.contains(gate), "precondition: base has {gate}");
        assert!(fenced.contains(gate), "fenced form dropped {gate}");
    }
}

/// Undo the owned splice of issue #2252.
fn unsplice_owner(owned: &str, holder: &str, partitions: &str) -> String {
    let gate_cte = format!(
        "WITH owner_gate AS MATERIALIZED ( \
             SELECT set_config('harvest.owner_claim', {holder}::text, true) AS owner_token, \
                    COALESCE((SELECT enabled FROM harvest_decision_owner_mode \
                              WHERE singleton), FALSE) AS owner_on \
         ), "
    );
    let gate = format!(
        "AND ( task_type <> 'workflow' \
             OR ( (SELECT owner_on FROM owner_gate) \
                  AND ( decision_partition IS NULL \
                        OR get_bit({partitions}::bytea, decision_partition) = 1 ) ) ) "
    );
    let holder_check = format!(
        "AND ( task_type <> 'workflow' OR decision_partition IS NULL \
             OR EXISTS ( SELECT 1 FROM harvest_decision_owner o \
                         WHERE o.partition = harvest_task_queue.decision_partition \
                           AND o.holder = {holder}::text ) ) "
    );
    let rest = owned
        .strip_prefix(&gate_cte)
        .expect("the owned claim starts with its gate");
    format!("WITH {rest}")
        .replace(&gate, "")
        .replace(&holder_check, "")
        .replace(
            "AND ( task_type = 'workflow' OR sticky_worker_id IS NULL ",
            OWNER_STICKY_ANCHOR,
        )
}

/// Each owned form is its legacy form plus the splice, and nothing else
/// (issue #2252). So every gate pinned on the legacy form holds.
#[test]
fn every_owned_claim_query_is_its_legacy_query_plus_the_owner_gate() {
    for kind in [None, Some(TaskType::Workflow), Some(TaskType::Activity)] {
        for fenced in [false, true] {
            for fairness in [ClaimFairness::Off, ClaimFairness::Keys] {
                let legacy = claim_query_for(kind, fenced, fairness);
                let owned = owned_claim_query_for(kind, fenced, fairness);
                let (holder, partitions) = if fenced { ("$9", "$10") } else { ("$7", "$8") };
                assert_eq!(
                    unsplice_owner(owned, holder, partitions),
                    legacy,
                    "{kind:?} fenced={fenced} {fairness:?}"
                );
                assert!(!owned.contains(&format!("${}", if fenced { 11 } else { 9 })));
            }
        }
    }
    for fenced in [false, true] {
        let (legacy, holder, partitions) = if fenced {
            (claim_task_by_id_query_fenced(), "$10", "$11")
        } else {
            (claim_task_by_id_query(), "$8", "$9")
        };
        assert_eq!(
            unsplice_owner(owned_claim_by_id_query(fenced), holder, partitions),
            legacy
        );
    }
}

/// The owner take is the owned by-id claim keyed by the execution of a
/// workflow row, and nothing else (issue #2255). So every gate, the
/// guard and the holder check of the by-id claim hold.
#[test]
fn the_owner_take_is_the_owned_by_id_claim_keyed_by_execution() {
    for (fenced, bind) in [(false, "$7"), (true, "$9")] {
        let take = owned_claim_by_execution_query(fenced);
        let by_id = owned_claim_by_id_query(fenced);
        let rekeyed = take
            .replace(
                &format!(
                    "AND harvest_task_queue.workflow_exec_id = {bind} \
                     AND harvest_task_queue.task_type = 'workflow' "
                ),
                &format!("AND harvest_task_queue.id = {bind} "),
            )
            .replace(
                &format!("AND workflow_exec_id = {bind} AND task_type = 'workflow' "),
                &format!("AND id = {bind} "),
            );
        assert_eq!(rekeyed, by_id, "fenced={fenced}");
        assert_eq!(
            take.matches("harvest_task_queue.workflow_exec_id = ")
                .count(),
            1,
            "one candidate predicate"
        );
        assert_eq!(take.matches("set_config('harvest.owner_claim'").count(), 1);
    }
}

/// The owned gate reaches every scan of the default claim: three
/// candidate scans, `seek_held` and three head scans. A missed scan
/// could take a workflow task of another owner.
#[test]
fn the_owned_gate_reaches_every_scan() {
    let legacy = claim_task_query();
    let owned = owned_claim_query_for(None, false, ClaimFairness::Off);
    let scans = legacy.matches(OWNER_SESSION_ANCHOR).count();
    assert_eq!(scans, 7, "four gated scans and three head scans");
    assert_eq!(
        owned
            .matches("get_bit($8::bytea, decision_partition)")
            .count(),
        scans
    );
    assert_eq!(
        owned.matches("o.holder = $7::text").count(),
        4,
        "the holder check reaches every gated scan, not the heads"
    );
    assert_eq!(
        owned
            .matches("task_type = 'workflow' OR sticky_worker_id IS NULL")
            .count(),
        scans,
        "the sticky gate passes a workflow row in every scan"
    );
    assert_eq!(owned.matches("set_config('harvest.owner_claim'").count(), 1);
    let by_id = owned_claim_by_id_query(false);
    assert_eq!(
        by_id
            .matches("get_bit($9::bytea, decision_partition)")
            .count(),
        1
    );
    assert_eq!(by_id.matches("o.holder = $8::text").count(), 1);
    // The legacy text never mentions owner mode.
    for text in [legacy, claim_task_by_id_query()] {
        assert!(!text.contains("owner_gate"));
        assert!(!text.contains("decision_partition"));
    }
}

/// The fenced batch scan is the base scan plus the splice, and nothing
/// else (issue #1823).
#[test]
fn fenced_batched_candidates_query_is_the_base_query_plus_one_fence_cte() {
    let base = claim_task_batched_candidates_query();
    let fenced = claim_task_batched_candidates_query_fenced();
    assert!(!base.contains("harvest_shard_generation"));
    assert_eq!(fenced.matches("FROM harvest_shard_generation").count(), 1);
    assert!(fenced.contains("unnest($13::int4[], $14::int8[])"));
    assert!(!base.contains("$13"), "the base scan binds $1..$12 only");
    assert!(!fenced.contains("FOR SHARE"), "the probe takes no row lock");
    let unspliced = fenced
        .replacen(
            "WITH fence AS MATERIALIZED ( SELECT 1 AS ok FROM harvest_shard_generation g \
             LEFT JOIN unnest($13::int4[], $14::int8[]) AS p(shard_id, generation) \
             ON g.shard_id = p.shard_id AND g.generation = p.generation \
             HAVING count(*) = cardinality($13::int4[]) \
             AND count(p.shard_id) = count(*) ), ",
            "WITH ",
            1,
        )
        .replacen("CROSS JOIN fence ", "", 1);
    assert_eq!(unspliced, base, "the splice must change nothing else");
}

/// The single-row fenced query differs from the base only by the fence.
#[test]
fn the_shared_splice_keeps_the_single_row_fenced_query_text() {
    let unspliced = claim_task_query_fenced()
        .replacen(
            "WITH fence AS MATERIALIZED ( SELECT 1 AS ok FROM harvest_shard_generation g \
             LEFT JOIN unnest($7::int4[], $8::int8[]) AS p(shard_id, generation) \
             ON g.shard_id = p.shard_id AND g.generation = p.generation \
             HAVING count(*) = cardinality($7::int4[]) \
             AND count(p.shard_id) = count(*) ), ",
            "WITH ",
            1,
        )
        .replace("CROSS JOIN fence ", "");
    // Each gated scan of the seek claim joins the fence (issues #1971,
    // #2420).
    assert_eq!(unspliced, claim_task_query());
}

/// Each slot key sits outside the `int4` range of the `hashtext`
/// concurrency keys, and away from each other tagged engine key.
#[test]
fn claim_slot_keys_stay_outside_the_hashtext_range_and_other_tags() {
    let tagged = [
        954_i64 << 32,
        1823_i64 << 32,
        18_230_i64 << 32,
        crate::partition_archive::EXPORT_LOCK_KEY,
    ];
    for table in [0, 1, 0x7FFF, u16::MAX] {
        for slot in [
            0,
            1,
            crate::builder::MAX_CLAIM_SLOTS_PER_SHARD - 1,
            u16::MAX,
        ] {
            let key = claim_slot_lock_key(table, slot);
            assert!(
                key > i64::from(i32::MAX),
                "slot key {key:#x} must be outside the hashtext range"
            );
            assert_eq!(key >> 32, CLAIM_SLOT_LOCK_CLASS, "the high word is the tag");
            for other in tagged {
                assert_ne!(key >> 32, other >> 32, "the tag differs from {other:#x}");
            }
        }
    }
}

/// The table tag and the slot each have their own bits.
#[test]
fn claim_slot_keys_separate_tables_and_slots() {
    assert_eq!(claim_slot_lock_key(0, 0), CLAIM_SLOT_LOCK_CLASS << 32);
    assert_eq!(claim_slot_lock_key(0, 3), (CLAIM_SLOT_LOCK_CLASS << 32) | 3);
    assert_eq!(
        claim_slot_lock_key(1, 0),
        (CLAIM_SLOT_LOCK_CLASS << 32) | (1 << 16)
    );
    let keys: std::collections::HashSet<i64> = [0, 1]
        .iter()
        .flat_map(|table| (0..4).map(move |slot| claim_slot_lock_key(*table, slot)))
        .collect();
    assert_eq!(keys.len(), 8, "two tables of four slots give eight keys");
}

/// The slot statement uses the single-argument try lock in `WHERE`, so
/// it never waits and takes at most one slot.
#[test]
fn the_claim_slot_statement_tries_each_slot_once_and_stops() {
    let sql = take_claim_slot_query();
    assert!(sql.contains("WHERE pg_try_advisory_xact_lock( "), "{sql}");
    assert!(
        sql.contains("($1::int8 << 32)")
            && sql.contains("to_regclass('harvest_task_queue')::oid::int8 & 65535) << 16")
            && sql.contains("| ((s.slot + $3) % $2))"),
        "the SQL key follows claim_slot_lock_key: {sql}"
    );
    assert!(sql.trim_end().ends_with("LIMIT 1"), "{sql}");
    assert!(
        !sql.contains("ORDER BY"),
        "an order would test every row: {sql}"
    );
    assert!(
        !sql.contains("pg_advisory_xact_lock("),
        "never a waiting lock: {sql}"
    );
    let select_list = &sql[..sql.find("FROM").expect("the statement has a FROM")];
    assert!(
        !select_list.contains("advisory"),
        "a lock in the select list runs before the limit: {sql}"
    );
}

/// Every production file of `queue/`, joined in path order (issue #2880).
///
/// The source guards below read the queue as one text. The split into files
/// must not narrow what they scan. Each `tests.rs` is left out, so a guard
/// never matches its own literal. A Windows checkout can use CRLF line ends,
/// and the scans match LF.
fn production_source() -> String {
    fn collect(dir: &std::path::Path, files: &mut Vec<std::path::PathBuf>) {
        for entry in std::fs::read_dir(dir).expect("read a queue directory") {
            let path = entry.expect("read a queue directory entry").path();
            if path.is_dir() {
                collect(&path, files);
            } else if path.extension().is_some_and(|ext| ext == "rs")
                && path.file_name().is_some_and(|name| name != "tests.rs")
            {
                files.push(path);
            }
        }
    }
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src/queue");
    let mut files = Vec::new();
    collect(&dir, &mut files);
    files.sort();
    files
        .iter()
        .map(|path| std::fs::read_to_string(path).expect("read a queue source file"))
        .collect::<Vec<_>>()
        .join("\n")
        .replace("\r\n", "\n")
}

/// Every public claim entry point applies the DR fence (issue #1823).
///
/// The test reads each production file of `queue/`. A top-level
/// `async fn claim_task*`, public or private, passes when its body calls
/// `fence_binding`, or calls another variant that passes. A private
/// helper is scanned too, so a public variant may reach the fence through
/// it (issue #1976). Comment lines do not count. A new claim variant
/// without the fence fails here, not during a failover.
#[test]
fn every_claim_variant_applies_the_dr_fence() {
    let full = production_source();
    let source = full.as_str();
    let mut variants: Vec<(String, String)> = Vec::new();
    for prefix in ["\npub async fn ", "\npub(super) async fn ", "\nasync fn "] {
        let marker = format!("{prefix}claim_task");
        let mut rest = source;
        while let Some(start) = rest.find(&marker) {
            let tail = &rest[start + prefix.len()..];
            let name_end = tail.find('(').expect("fn name ends at its parameter list");
            let body_start = tail.find("{\n").expect("fn body opens a block");
            let body_end = tail.find("\n}\n").expect("fn body ends at column zero");
            let code: String = tail[body_start..body_end]
                .lines()
                .filter(|line| !line.trim_start().starts_with("//"))
                .collect::<Vec<_>>()
                .join("\n");
            variants.push((tail[..name_end].to_string(), code));
            rest = &tail[body_end..];
        }
    }
    // A call to `name(` that is not the tail of a longer identifier.
    let calls = |body: &str, name: &str| {
        let needle = format!("{name}(");
        body.match_indices(&needle).any(|(at, _)| {
            body[..at]
                .chars()
                .next_back()
                .is_none_or(|c| !(c.is_alphanumeric() || c == '_'))
        })
    };
    let mut fenced: Vec<&str> = Vec::new();
    loop {
        let before = fenced.len();
        for (name, body) in &variants {
            let calls_fenced = fenced.iter().any(|f| calls(body, f));
            if !fenced.contains(&name.as_str()) && (calls(body, "fence_binding") || calls_fenced) {
                fenced.push(name);
            }
        }
        if fenced.len() == before {
            break;
        }
    }
    for (name, _) in &variants {
        assert!(
            fenced.contains(&name.as_str()),
            "`{name}` must apply the DR fence through `fence_binding`"
        );
    }
    let variants: Vec<&str> = variants.iter().map(|(name, _)| name.as_str()).collect();
    for expected in [
        "claim_task",
        "claim_task_on_shard",
        "claim_task_of_kind_on_shard",
        "claim_task_by_id_on_shard",
        "claim_task_batched",
        "claim_task_batched_on_shard",
    ] {
        assert!(
            variants.contains(&expected),
            "the scan must find `{expected}`: {variants:?}"
        );
    }
}

/// **A paused activity must never hold a workflow task.**
///
/// `harvest_task_queue.activity_name` is `Nullable<Text>`: workflow tasks
/// carry `NULL`. In SQL, `NULL = ANY(array)` is `NULL`, and `NOT NULL` is
/// `NULL`, which is not `TRUE`. So a bare `NOT (activity_name = ANY(paused))`
/// filters out **every workflow task in the fleet** once one activity is
/// paused. A surgical containment control then causes a total outage.
///
/// The `$6` capability-miss gate has a
/// `task_type != 'activity' OR activity_name IS NULL` prefix against this.
/// This test pins the same defence onto the pause gate.

#[test]
fn claim_query_activity_pause_gate_never_holds_workflow_tasks() {
    let sql = claim_task_query();
    let gate = "task_type != 'activity' \
               OR activity_name IS NULL \
               OR NOT (activity_name = ANY(paused_activities.names))";
    let normalized: String = sql.split_whitespace().collect::<Vec<_>>().join(" ");
    let expected: String = gate.split_whitespace().collect::<Vec<_>>().join(" ");
    assert!(
        normalized.contains(&expected),
        "the activity-pause gate must short-circuit on non-activity rows \
         and on a NULL activity_name before testing array membership, or a \
         single paused activity halts every workflow task in the fleet. \
         expected to find:\n  {expected}\nin:\n{sql}"
    );
}

/// A pause holds *dispatch*: the gate lives in the PENDING-selection
/// predicate, never in the terminal/RUNNING paths, so in-flight work is
/// untouched (issue #807 AC4). Mirrors
/// `queue_pause_gate_appears_once_in_the_claim_candidate_scan`.
#[test]
fn activity_pause_gate_appears_once_in_the_claim_candidate_scan() {
    assert_eq!(
        claim_task_query()
            .matches("harvest_activity_pauses")
            .count(),
        1,
        "the activity-pause gate belongs only in the candidate (PENDING) \
         scan, so an already-RUNNING instance runs to completion"
    );
}

/// Both queries that "mirror every claim-time gate" must mirror the
/// activity-pause gate too. Otherwise a held backlog shows as unmet demand
/// or a stale oldest-pending age. That drives a false capacity alert during
/// the incident the hold exists for.
#[test]
fn claim_gate_mirrors_carry_the_activity_pause_predicate() {
    assert!(
        oldest_pending_ages_query().contains(&crate::activity_pause::activity_pause_anti_join(
            "harvest_task_queue"
        )),
        "oldest_pending_ages must mirror the activity-pause gate"
    );
    assert!(
        claimable_pending_demand_query()
            .contains(&crate::activity_pause::activity_pause_anti_join("tq")),
        "claimable_pending_demand_by_queue must mirror the activity-pause gate"
    );
    // Pin the `task_type` scoping explicitly, not only via the renderer.
    // No behavioural test asserts the predicate shape of these read paths.
    // A workflow row's `activity_name` is not always NULL. Removing the
    // guard brings back the `mixed_signal_suspension` sentinel hazard,
    // with CI still green.
    let scoping = format!(
        "task_type = '{}'",
        crate::activity_pause::ACTIVITY_TASK_TYPE
    );
    assert!(
        oldest_pending_ages_query().contains(&scoping),
        "oldest_pending_ages must scope the activity-pause gate by task_type"
    );
    assert!(
        claimable_pending_demand_query().contains(&scoping),
        "claimable_pending_demand_by_queue must scope the activity-pause gate by task_type"
    );
}

// ── Per-key concurrency: claim gate + its recheck (issue #247) ──────────

/// The candidate-side concurrency gate must use the pre-filtered
/// `concurrency_running_counts` lookup, never the old per-row correlated
/// `COUNT(*)` subquery. The `NOTE` above `claim_task_query` gives the
/// measured cost: +644% in `docs/performance.md`, even at low contention.
/// A candidate-side subquery re-runs once per row the sort walks toward
/// `LIMIT 1`.
///
/// The advisory-lock-guarded recheck in the `claimed` CTE is NOT
/// rewritten (see the `NOTE`). It runs at most once per claim, so one
/// fresh read under the lock is cheap and correctness-critical. A reuse of
/// the pre-filtered snapshot would give a stale count. That would let
/// through the race the advisory lock exists to close. This test pins the recheck to the
/// correlated form, so a refactor cannot merge the two lookups.
#[test]
fn claim_query_concurrency_gate_matches_the_authoritative_recheck() {
    let sql = claim_task_query();
    assert!(
        sql.contains("concurrency_pending_keys AS MATERIALIZED"),
        "the concurrency-key pre-filter must be forced to materialize \
         once per claim, not be inlined back into a per-row correlated \
         subquery; got:\n{sql}"
    );
    assert!(
        sql.contains("concurrency_running_counts AS MATERIALIZED"),
        "the RUNNING-count aggregate must be forced to materialize once \
         per claim; got:\n{sql}"
    );
    assert!(
        sql.contains(
            "concurrency_pending_keys AS MATERIALIZED ( \
         SELECT DISTINCT concurrency_key, task_type \
         FROM harvest_task_queue \
         WHERE queue_name = ANY($2)"
        ),
        "concurrency_pending_keys must scope to this claim's own queue \
         set ($2), not the whole table -- otherwise the aggregate below \
         pays for every concurrency key in the deployment, not just the \
         ones this claim attempt could possibly select; got:\n{sql}"
    );
    assert!(
        sql.contains(
            "concurrency_running_counts AS MATERIALIZED ( \
         SELECT t.concurrency_key, t.task_type, COUNT(*) AS running_count \
         FROM harvest_task_queue t \
         WHERE t.state = 'RUNNING' \
           AND t.worker_id IS NOT NULL \
           AND t.concurrency_key IN (SELECT concurrency_key FROM concurrency_pending_keys) \
         GROUP BY t.concurrency_key, t.task_type"
        ),
        "concurrency_running_counts must narrow to the pre-filtered key \
         set and preserve the worker_id IS NOT NULL guard the old \
         correlated subquery had; got:\n{sql}"
    );
    assert!(
        sql.contains(
            "OR COALESCE(( \
                   SELECT rc.running_count FROM concurrency_running_counts rc \
                   WHERE rc.concurrency_key = harvest_task_queue.concurrency_key \
                     AND rc.task_type = harvest_task_queue.task_type \
               ), 0) < harvest_task_queue.concurrency_cap"
        ),
        "the candidate-side check must be a COALESCE(lookup, 0) < cap \
         comparison against the materialized aggregate, reproducing the \
         correlated subquery's implicit zero for a key with no matching \
         RUNNING rows; got:\n{sql}"
    );
    assert!(
        !sql.contains("inner_q"),
        "the old per-row correlated COUNT(*) subquery (aliased inner_q) \
         must be gone from the candidate scan entirely; got:\n{sql}"
    );

    // The authoritative recheck in `claimed` is a SEPARATE single-row
    // read. A refactor must not fold it into the pre-filtered lookup,
    // which is stale by the time the lock is held.
    assert!(
        sql.contains(
            "SELECT COUNT(*) FROM harvest_task_queue recheck \
                          WHERE recheck.concurrency_key = candidate.concurrency_key \
                            AND recheck.task_type = candidate.task_type \
                            AND recheck.state = 'RUNNING' \
                            AND recheck.worker_id IS NOT NULL"
        ),
        "the claimed CTE's authoritative recheck must remain the \
         original correlated-subquery form, re-evaluated fresh under \
         the advisory-lock guard; got:\n{sql}"
    );
    assert_eq!(
        sql.matches("pg_try_advisory_xact_lock").count(),
        1,
        "the advisory-lock guard belongs only in the claimed CTE's \
         recheck, exactly once; got:\n{sql}"
    );
}

/// `concurrency_running_counts` and `concurrency_pending_keys` each appear
/// twice: one CTE definition and one reference.
/// Like `queue_pause_gate_appears_once_in_the_claim_candidate_scan`, this
/// guards against accidental duplication.
#[test]
fn concurrency_gate_ctes_are_defined_and_referenced_exactly_once_each() {
    let sql = claim_task_query();
    assert_eq!(
        sql.matches("concurrency_pending_keys").count(),
        2,
        "concurrency_pending_keys: one CTE definition + one reference \
         from concurrency_running_counts's IN (...); got:\n{sql}"
    );
    assert_eq!(
        sql.matches("concurrency_running_counts").count(),
        2,
        "concurrency_running_counts: one CTE definition + one reference \
         from the candidate-side COALESCE lookup; got:\n{sql}"
    );
}

/// Each window count CTE of each claim form probes the key index once per
/// pending key. A scan of every `RUNNING` row is the cost that this form
/// removes. `keyed_claim_running_counts_tests` measures it. The full scan
/// keeps one pass, so the planner can choose by its estimates.
#[test]
fn window_running_counts_probe_once_per_pending_key() {
    let mut variants: Vec<&str> = vec![
        claim_task_full_scan_query(),
        claim_task_by_id_query(),
        claim_task_by_id_query_fenced(),
    ];
    for fenced in [false, true] {
        variants.push(owned_claim_by_id_query(fenced));
        variants.push(owned_claim_by_execution_query(fenced));
    }
    for kind in [None, Some(TaskType::Workflow), Some(TaskType::Activity)] {
        for fenced in [false, true] {
            for fairness in [ClaimFairness::Off, ClaimFairness::Keys] {
                variants.push(claim_query_for(kind, fenced, fairness));
                variants.push(owned_claim_query_for(kind, fenced, fairness));
            }
            for owned in [false, true] {
                variants.push(window_claim_query_for(kind, fenced, owned));
            }
        }
    }
    let probe = |counts: &str, keys: &str| {
        format!(
            "{counts} AS MATERIALIZED ( \
             SELECT k.concurrency_key, c.task_type, c.running_count \
             FROM (SELECT DISTINCT concurrency_key FROM {keys}) k \
             CROSS JOIN LATERAL ( \
             SELECT t.task_type, COUNT(*) AS running_count FROM harvest_task_queue t \
             WHERE t.concurrency_key = k.concurrency_key \
             AND t.state = 'RUNNING' AND t.worker_id IS NOT NULL \
             GROUP BY t.task_type ) c )"
        )
    };
    let single_pass = "concurrency_running_counts AS MATERIALIZED ( \
         SELECT t.concurrency_key, t.task_type, COUNT(*) AS running_count \
         FROM harvest_task_queue t WHERE t.state = 'RUNNING' \
         AND t.worker_id IS NOT NULL \
         AND t.concurrency_key IN (SELECT concurrency_key FROM concurrency_pending_keys) \
         GROUP BY t.concurrency_key, t.task_type )";
    for sql in variants {
        let sql = sql.split_whitespace().collect::<Vec<_>>().join(" ");
        let mut found = 0;
        for (counts, keys) in [
            ("seek_running_counts", "seek_pending_keys"),
            ("seek_deep_running_counts", "seek_deep_pending_keys"),
        ] {
            if sql.contains(&format!("{counts} AS MATERIALIZED")) {
                found += 1;
                assert_eq!(
                    sql.matches(&probe(counts, keys)).count(),
                    1,
                    "{counts} must probe once per key of {keys}; got:\n{sql}"
                );
            }
        }
        if sql.contains("concurrency_running_counts AS MATERIALIZED") {
            found += 1;
            assert_eq!(
                sql.matches(single_pass).count(),
                1,
                "the full scan keeps one pass over the running rows; got:\n{sql}"
            );
        }
        assert!(found > 0, "a claim form has a running count; got:\n{sql}");
    }
}

// ── Batched seek-and-refine claim (issue #1340) ──────────────────────────

/// The batch scan must drop the concurrency-key soft filter entirely.
/// That is the whole point of moving the gate to a per-candidate
/// authoritative recheck, instead of a batch-wide predicate.
#[test]
fn claim_task_batched_candidates_query_omits_the_concurrency_gate() {
    let sql = claim_task_batched_candidates_query();
    assert!(
        !sql.contains("concurrency_pending_keys"),
        "the batch scan must not pre-filter or aggregate concurrency \
         keys -- that work belongs in the per-candidate recheck; got:\n{sql}"
    );
    assert!(
        !sql.contains("concurrency_running_counts"),
        "the batch scan must not aggregate RUNNING counts; got:\n{sql}"
    );
    assert!(
        // The paren is part of the needle, not decoration. A bare
        // "advisory_xact_lock" substring confuses
        // `queue_pause::tests::queue_pause_owns_the_two_argument_advisory_keyspace`'s
        // source scanner. It then mis-attributes this file's own next
        // unrelated call as the advisory-lock call.
        !sql.contains("pg_try_advisory_xact_lock("),
        "the advisory lock belongs only in the per-candidate attempt \
         query, never in the batch scan; got:\n{sql}"
    );
    assert!(
        sql.contains("concurrency_key, concurrency_cap"),
        "the batch scan must still SELECT the concurrency columns, so \
         the per-candidate recheck has them without a second lookup; \
         got:\n{sql}"
    );
}

/// Every OTHER gate in [`claim_task_query`] must still appear, byte for
/// byte, in the batch scan. This module is scoped to moving ONE gate
/// (concurrency). It does not drop any of the rest.
#[test]
fn claim_task_batched_candidates_query_preserves_every_other_gate() {
    let sql = claim_task_batched_candidates_query();
    for clause in [
        "paused_queues AS MATERIALIZED",
        "paused_activities AS MATERIALIZED",
        "NOT (harvest_task_queue.queue_name = ANY(paused_queues.names))",
        "schedule_to_close_at IS NULL",
        "sticky_worker_id IS NULL",
        "session_id IS NULL",
        "required_build_id IS NULL",
        "task_type <> 'workflow'",
        "NOT (activity_name = ANY($6))",
        "WHERE left(marked, 1) = chr(1)",
        "NOT (activity_name = ANY(paused_activities.names))",
        "required_capabilities IS NULL",
        "required_capabilities IS NOT NULL",
        "rate_limit_key IS NULL",
    ] {
        assert!(
            sql.contains(clause),
            "batch scan must preserve the unrelated gate clause {clause:?}; \
             got:\n{sql}"
        );
    }
}

/// The keyset cursor must carry all four sort columns. It must compare
/// them with an explicit `OR` chain. A plain row comparison cannot
/// express `ORDER BY ... DESC, ... DESC, ... ASC, ... ASC`'s mixed
/// directions. A 3-column cursor also silently drops ties past a batch
/// boundary (`docs/assays/0005-claim-batched-seek-and-refine.md`,
/// post-review item 1).
#[test]
fn claim_task_batched_candidates_query_cursor_covers_all_four_sort_columns() {
    let sql = claim_task_batched_candidates_query();
    assert!(
        sql.contains("$7::BOOL = FALSE"),
        "the cursor must be optional -- the first batch of an attempt \
         has no predecessor row to resume past; got:\n{sql}"
    );
    let due_tie = format!("{CLAIM_ORDER_DUE_SQL} = $10 AND id > $11");
    assert!(
        sql.contains(&due_tie),
        "the cursor's final tiebreak must compare id, not just \
         the due time, or tied rows are silently skipped; got:\n{sql}"
    );
    let due_after = format!("{CLAIM_ORDER_DUE_SQL} > $10");
    assert_eq!(
        sql.matches(&due_after).count() + sql.matches(&due_tie).count(),
        2,
        "the cursor OR-chain must have exactly one 'strictly after' \
         branch and one 'tied, break on id' branch for the due time; \
         got:\n{sql}"
    );
    assert_eq!(
        sql.matches("$10").count(),
        2,
        "only the two due-time branches bind $10; got:\n{sql}"
    );
}

/// The SQL interval and the public constant name one handicap (issue #1824).
#[test]
fn claim_order_due_sql_spells_the_new_start_handicap() {
    assert!(
        CLAIM_ORDER_DUE_SQL.contains(&format!("INTERVAL '{NEW_START_HANDICAP_SECS} seconds'")),
        "the SQL handicap must equal NEW_START_HANDICAP_SECS; got: {CLAIM_ORDER_DUE_SQL}"
    );
    assert!(CLAIM_ORDER_DUE_SQL.contains("new_start AND attempt = 0"));
}

/// Every claim variant sorts on the claim-order due time, after the
/// priority key (issue #1824).
#[test]
fn every_claim_query_sorts_on_the_claim_order_due_time() {
    let order_key = format!("END DESC, {CLAIM_ORDER_DUE_SQL} ASC");
    // Each candidate scan sorts on the claim key. A seek form has three
    // candidate scans. Its window, pin head and deep window copy the same due time
    // (issues #1971, #2420). Only its queue heads walk `scheduled_at`,
    // because inside one head the due time follows it.
    let variants = [
        (claim_task_query(), true),
        (claim_task_query_fenced(), true),
        (claim_task_by_id_query(), false),
        (claim_task_by_id_query_fenced(), false),
        (claim_task_query_for_kind(TaskType::Workflow, false), true),
        (claim_task_query_for_kind(TaskType::Activity, false), true),
        (claim_task_query_for_kind(TaskType::Workflow, true), true),
        (claim_task_query_for_kind(TaskType::Activity, true), true),
    ];
    for (sql, seek) in variants {
        assert_eq!(
            sql.matches(&order_key).count(),
            if seek { 3 } else { 1 },
            "the due time must sort right after the priority key; got:\n{sql}"
        );
        let window_key = format!("{CLAIM_ORDER_DUE_SQL} AS seek_due");
        assert_eq!(sql.matches(&window_key).count(), if seek { 3 } else { 0 });
        assert_eq!(
            sql.matches("scheduled_at ASC").count(),
            if seek { 2 } else { 0 },
            "got:\n{sql}"
        );
    }
    let batched = claim_task_batched_candidates_query();
    assert!(batched.contains(&format!("{CLAIM_ORDER_DUE_SQL} AS claim_due_at")));
    assert!(batched.contains("effective_priority DESC, claim_due_at ASC, id ASC"));
}

/// The expired-run gate (issue #1824) mirrors the timeout scanner, skips
/// a paused run, and takes no lock on the run row.
#[test]
fn expired_run_set_matches_the_scanner_and_takes_no_lock() {
    for clause in [
        "expired_runs AS MATERIALIZED",
        "WHERE state = 'RUNNING' AND deadline_at < NOW() UNION ALL",
        "WHERE state = 'RUNNING' AND chain_deadline_at < NOW()",
    ] {
        assert!(
            EXPIRED_RUNS_CTE_SQL.contains(clause),
            "missing {clause:?}; got:\n{EXPIRED_RUNS_CTE_SQL}"
        );
    }
    for lock in ["FOR UPDATE", "FOR SHARE", "FOR KEY SHARE"] {
        assert!(
            !EXPIRED_RUNS_CTE_SQL.contains(lock),
            "a run lock would invert the scanner's order"
        );
    }
    assert!(EXPIRED_RUN_GATE_SQL.contains("workflow_exec_id IS NULL"));
    assert!(EXPIRED_RUN_GATE_SQL.contains("NOT EXISTS"));
}

/// The batched attempt re-checks the run deadline on its own fresh clock
/// and gates both the debit and the claim on it (issue #1824).
#[test]
fn batched_attempt_rechecks_the_run_deadline_on_now_ts() {
    let sql = claim_batched_candidate_attempt_query();
    assert!(
        sql.contains("e.deadline_at < (SELECT ts FROM now_ts)"),
        "got:\n{sql}"
    );
    assert!(
        sql.contains("e.chain_deadline_at < (SELECT ts FROM now_ts)"),
        "got:\n{sql}"
    );
    assert_eq!(
        sql.matches("AND NOT (SELECT expired FROM run_expired)")
            .count(),
        2,
        "the debit and the claim both read the re-check; got:\n{sql}"
    );
    assert!(
        sql.starts_with("WITH now_ts AS"),
        "now_ts stays the leading CTE"
    );
}

/// The single-row claim re-checks the run deadline after the bucket lock,
/// and gates the debit and the claim on it (issue #1824).
#[test]
fn single_row_claim_rechecks_the_run_deadline_after_the_bucket_lock() {
    let variants = [
        claim_task_query(),
        claim_task_query_fenced(),
        claim_task_by_id_query(),
        claim_task_by_id_query_fenced(),
        claim_task_query_for_kind(TaskType::Workflow, false),
        claim_task_query_for_kind(TaskType::Activity, true),
    ];
    for sql in variants {
        assert_eq!(
            sql.matches(FRESH_RUN_DEADLINE_CTES_SQL).count(),
            1,
            "got:\n{sql}"
        );
        assert_eq!(
            sql.matches("AND NOT (SELECT expired FROM run_expired_now)")
                .count(),
            2,
            "the debit and the claim both read the re-check; got:\n{sql}"
        );
    }
    let ctes = FRESH_RUN_DEADLINE_CTES_SQL;
    let lock = ctes.find("FOR UPDATE OF b").expect("bucket lock");
    let run = ctes.find("run_expired_now").expect("run check");
    assert!(lock < run, "the clock is read after the lock");
    assert!(
        !ctes.contains("FOR KEY SHARE"),
        "the run row is never locked"
    );
    assert_eq!(
        ctes.matches("FOR UPDATE").count(),
        1,
        "only the bucket is locked"
    );
}

/// Every claim variant carries the expired-run set once, and its gate
/// once in each gated scan (issues #1824, #1971, #2420).
#[test]
fn every_claim_query_skips_expired_runs() {
    let variants = [
        (claim_task_query(), 4),
        (claim_task_query_fenced(), 4),
        (claim_task_by_id_query(), 1),
        (claim_task_by_id_query_fenced(), 1),
        (claim_task_query_for_kind(TaskType::Workflow, false), 4),
        (claim_task_query_for_kind(TaskType::Activity, false), 4),
        (claim_task_query_for_kind(TaskType::Workflow, true), 4),
        (claim_task_query_for_kind(TaskType::Activity, true), 4),
        (claim_task_batched_candidates_query(), 1),
    ];
    for (sql, scans) in variants {
        assert_eq!(sql.matches(EXPIRED_RUNS_CTE_SQL).count(), 1, "got:\n{sql}");
        assert_eq!(
            sql.matches(EXPIRED_RUN_GATE_SQL).count(),
            scans,
            "got:\n{sql}"
        );
    }
    let base = claim_task_query();
    let candidate = base.find("candidate AS (").expect("candidate CTE");
    let gate = base.find(EXPIRED_RUN_GATE_SQL).expect("gate");
    let claimed = base.find("claimed AS (").expect("claimed CTE");
    assert!(
        candidate < gate && gate < claimed,
        "the gate sits in a candidate scan"
    );
}

// ── Seek window (issue #1971) ──────────────────────────────────────────

/// The text of one top-level CTE of `sql`, from its name to the next CTE.
fn cte<'a>(sql: &'a str, name: &str, next: &str) -> &'a str {
    let start = [format!("WITH {name} AS"), format!(", {name} AS")]
        .iter()
        .find_map(|head| sql.find(head.as_str()))
        .unwrap_or_else(|| panic!("no {name} CTE in:\n{sql}"));
    let end = sql[start + 2..]
        .find(&format!(", {next} AS"))
        .unwrap_or_else(|| panic!("no {next} CTE after {name} in:\n{sql}"));
    &sql[start..start + 2 + end]
}

/// The default claim reads a bounded, index-ordered window per queue head.
///
/// Each head is one equality range of `idx_harvest_tq_claim_seek`. The
/// window must never read the whole due backlog.
#[test]
fn claim_query_reads_a_bounded_seek_window_per_queue_head() {
    assert_eq!(
        claim_seek_window_sql!(),
        CLAIM_SEEK_WINDOW.to_string(),
        "the SQL window and the public constant name one size"
    );
    let sql = claim_task_query();
    let heads = cte(sql, "seek_heads", "seek_bounds");
    for clause in [
        "seek_heads AS MATERIALIZED",
        "FROM (SELECT DISTINCT name FROM unnest($2::text[]) AS u(name)) AS q",
        "CROSS JOIN LATERAL",
        "WHERE queue_name = q.name",
        "AND (new_start AND attempt = 0) >= k.new_start_head \
         AND (new_start AND attempt = 0) <= k.new_start_head",
        "ORDER BY (new_start AND attempt = 0), priority DESC, scheduled_at ASC",
        "WHERE sticky_worker_id >= $1 AND sticky_worker_id <= $1",
        "ORDER BY sticky_worker_id, queue_name, priority DESC, scheduled_at OFFSET 0 ) pins",
        "ORDER BY seek_priority DESC, seek_due ASC",
        "WHERE NOT (q.name = ANY(paused_queues.names))",
    ] {
        assert!(heads.contains(clause), "missing {clause:?} in:\n{heads}");
    }
    assert_eq!(
        heads.matches(&format!("LIMIT {CLAIM_SEEK_WINDOW}")).count(),
        2,
        "the queue heads and the pin head are each bounded; got:\n{heads}"
    );
    assert!(
        heads.contains("WHERE $4::BIGINT IS NULL OR $4::BIGINT <= 0"),
        "ageing reorders at claim time, so it empties the window; got:\n{heads}"
    );
}

/// The window candidate passes the guard against every full head.
#[test]
fn claim_query_guards_the_window_against_every_full_head() {
    let sql = claim_task_query();
    assert!(
        cte(sql, "seek_bounds", "seek_pending_keys")
            .contains(&format!("WHERE seek_rn = {CLAIM_SEEK_WINDOW}")),
        "only a full head bounds the rows outside the window; got:\n{sql}"
    );
    let seek = cte(sql, "seek_candidate", "seek_held");
    for clause in [
        "AND harvest_task_queue.ctid = ANY(ARRAY( SELECT w.seek_ctid FROM seek_heads w",
        "NOT EXISTS (SELECT 1 FROM seek_bounds b",
        "FROM seek_running_counts rc",
        "FOR UPDATE SKIP LOCKED",
    ] {
        assert!(seek.contains(clause), "missing {clause:?} in:\n{seek}");
    }
    assert!(
        !seek.contains("concurrency_running_counts"),
        "the window must not read the backlog-wide count CTE; got:\n{seek}"
    );
}

/// Each window scan of each claim form reads its rows by `ctid`, not by
/// primary key (issue #2547).
#[test]
fn claim_query_window_scans_read_rows_by_ctid() {
    assert!(claim_seek_row_sql!().starts_with("id AS seek_id, ctid AS seek_ctid, "));
    let mut variants = Vec::new();
    for kind in [None, Some(TaskType::Workflow), Some(TaskType::Activity)] {
        for fenced in [false, true] {
            variants.push(claim_query_for(kind, fenced, ClaimFairness::Off));
            variants.push(owned_claim_query_for(kind, fenced, ClaimFairness::Off));
        }
    }
    for sql in variants {
        assert!(
            cte(sql, "seek_heads", "seek_bounds").contains("SELECT h.seek_id, h.seek_ctid, "),
            "the window carries the ctid of each row; got:\n{sql}"
        );
        assert_eq!(
            cte(sql, "seek_deep_window", "seek_deep_bounds")
                .matches("SELECT seek_id, seek_ctid, ")
                .count(),
            2,
            "both arms of the deep window carry the ctid; got:\n{sql}"
        );
        for (from, to) in [
            ("seek_candidate", "seek_held"),
            ("seek_held", "seek_contended"),
            ("seek_deep_candidate", "legacy_candidate"),
        ] {
            let scan = cte(sql, from, to);
            assert_eq!(
                scan.matches("AND harvest_task_queue.ctid = ANY(ARRAY( SELECT w.seek_ctid FROM ")
                    .count(),
                1,
                "{from} reads its rows by ctid; got:\n{scan}"
            );
            assert!(
                !scan.contains("harvest_task_queue.id = ANY"),
                "{from} must not probe the primary key; got:\n{scan}"
            );
        }
    }
}

/// The full scan runs only when the window cannot decide.
#[test]
fn claim_query_falls_back_to_the_full_scan_only_when_the_window_cannot_decide() {
    let sql = claim_task_query();
    let legacy = cte(sql, "legacy_candidate", "candidate");
    assert!(
        legacy.contains(
            "AND NOT EXISTS (SELECT 1 FROM seek_candidate) \
             AND NOT EXISTS (SELECT 1 FROM seek_deep_candidate) \
             AND (EXISTS (SELECT 1 FROM seek_bounds) \
             AND (NOT EXISTS (SELECT 1 FROM seek_contended) \
             OR EXISTS (SELECT 1 FROM seek_deep_bounds)) \
             OR ($4::BIGINT IS NOT NULL AND $4::BIGINT > 0)) "
        ),
        "the fallback needs empty window results and a remaining bound or ageing; \
         got:\n{legacy}"
    );
    assert!(legacy.contains("FROM concurrency_running_counts rc"));
    assert!(
        sql.contains(
            "candidate AS ( SELECT * FROM seek_candidate \
             UNION ALL SELECT * FROM seek_deep_candidate \
             UNION ALL SELECT * FROM legacy_candidate )"
        ),
        "got:\n{sql}"
    );
}

/// The deep window runs only for the heads that peer claims hold, and
/// reads a bounded prefix of each (issue #2420).
#[test]
fn claim_query_reads_a_bounded_deep_window_only_for_held_heads() {
    assert_eq!(
        claim_deep_seek_window_sql!(),
        CLAIM_DEEP_SEEK_WINDOW.to_string(),
        "the SQL deep window and the public constant name one size"
    );
    let sql = claim_task_query();
    let held = cte(sql, "seek_held", "seek_contended");
    for clause in [
        "seek_held AS MATERIALIZED",
        "AND harvest_task_queue.ctid = ANY(ARRAY( SELECT w.seek_ctid FROM seek_heads w",
        "NOT EXISTS (SELECT 1 FROM seek_bounds b",
        "AND NOT EXISTS (SELECT 1 FROM seek_candidate) ",
        "FROM seek_running_counts rc",
    ] {
        assert!(held.contains(clause), "missing {clause:?} in:\n{held}");
    }
    let contended = cte(sql, "seek_contended", "seek_deep_rows");
    assert!(
        contended.contains("JOIN seek_held x ON x.id = w.seek_id"),
        "{contended}"
    );
    let rows = cte(sql, "seek_deep_rows", "seek_deep_window");
    for clause in [
        "FROM seek_contended c",
        "WHERE queue_name = c.head_queue AND task_type = c.head_kind",
        "AND (new_start AND attempt = 0) >= c.head_new_start \
         AND (new_start AND attempt = 0) <= c.head_new_start",
        "ORDER BY (new_start AND attempt = 0), priority DESC, scheduled_at ASC",
        "PARTITION BY c.head_queue, c.head_kind, c.head_new_start",
    ] {
        assert!(rows.contains(clause), "missing {clause:?} in:\n{rows}");
    }
    assert_eq!(
        rows.matches(&format!("LIMIT {CLAIM_DEEP_SEEK_WINDOW} "))
            .count(),
        1,
        "each held head reads a bounded prefix; got:\n{rows}"
    );
    let bounds = cte(sql, "seek_deep_bounds", "seek_deep_pending_keys");
    for clause in [
        "FROM seek_bounds b WHERE NOT EXISTS ( SELECT 1 FROM seek_contended c",
        "AND c.head_new_start = b.bound_new_start",
        &format!("WHERE seek_rn = {CLAIM_DEEP_SEEK_WINDOW}"),
    ] {
        assert!(bounds.contains(clause), "missing {clause:?} in:\n{bounds}");
    }
    let deep = cte(sql, "seek_deep_candidate", "legacy_candidate");
    for clause in [
        "AND harvest_task_queue.ctid = ANY(ARRAY( SELECT w.seek_ctid FROM seek_deep_window w",
        "NOT EXISTS (SELECT 1 FROM seek_deep_bounds b",
        "AND NOT EXISTS (SELECT 1 FROM seek_candidate) \
         AND EXISTS (SELECT 1 FROM seek_contended) ",
        "FROM seek_deep_running_counts rc",
        "LIMIT 1 FOR UPDATE SKIP LOCKED",
    ] {
        assert!(deep.contains(clause), "missing {clause:?} in:\n{deep}");
    }
    for scan in [held, deep] {
        assert!(
            !scan.contains("concurrency_running_counts"),
            "a window scan must not read the backlog-wide count CTE; got:\n{scan}"
        );
    }
}

/// Every candidate scan carries the same gates, so a window cannot pick
/// a row that the full scan would reject. `seek_held` carries them too,
/// so a row that a gate rejects never starts the deep window.
#[test]
fn every_candidate_scan_carries_every_gate() {
    let sql = claim_task_query();
    let seek = cte(sql, "seek_candidate", "seek_held");
    let held = cte(sql, "seek_held", "seek_contended");
    let deep = cte(sql, "seek_deep_candidate", "legacy_candidate");
    let legacy = cte(sql, "legacy_candidate", "candidate");
    for gate in [
        "NOT (harvest_task_queue.queue_name = ANY(paused_queues.names))",
        "schedule_to_close_at IS NULL",
        "sticky_until <= NOW()",
        "session_id IS NULL",
        "required_build_id IS NULL",
        "e.state = 'PAUSED'",
        EXPIRED_RUN_GATE_SQL,
        "OR NOT (activity_name = ANY($6))",
        "OR NOT (activity_name = ANY(paused_activities.names))",
        "jsonb_array_elements(required_capabilities)",
        "harvest_rate_limit_buckets b",
        "FOR UPDATE SKIP LOCKED",
    ] {
        assert!(seek.contains(gate), "window scan lacks {gate:?}");
        assert!(deep.contains(gate), "deep window scan lacks {gate:?}");
        assert!(legacy.contains(gate), "full scan lacks {gate:?}");
        if gate != "FOR UPDATE SKIP LOCKED" {
            assert!(held.contains(gate), "seek_held lacks {gate:?}");
        }
    }
    assert!(!held.contains("FOR UPDATE"), "seek_held takes no lock");
}

/// The post-claim cap re-check counts what the claim counts, and gives
/// back only this worker's own capped claim.
#[test]
fn the_cap_recheck_counts_what_the_claim_counts() {
    let release = release_claim_if_over_cap_query();
    for clause in [
        "WHERE id = $1 AND (CASE WHEN state = 'RUNNING' AND worker_id = $2 \
         AND concurrency_key IS NOT NULL AND concurrency_cap IS NOT NULL THEN true END)",
        "attempt = GREATEST(attempt - 1, 0)",
        "concurrency_key IS NOT NULL AND concurrency_cap IS NOT NULL",
        "recheck.concurrency_key = harvest_task_queue.concurrency_key",
        "recheck.task_type = harvest_task_queue.task_type",
        "recheck.state = 'RUNNING' AND recheck.worker_id IS NOT NULL",
        ") > harvest_task_queue.concurrency_cap",
    ] {
        assert!(
            release.contains(clause),
            "missing {clause:?} in:\n{release}"
        );
    }
    let claim = claim_task_query();
    for clause in [
        "recheck.task_type = candidate.task_type",
        "AND recheck.state = 'RUNNING' AND recheck.worker_id IS NOT NULL",
        ") < candidate.concurrency_cap",
    ] {
        assert!(claim.contains(clause), "the claim lacks {clause:?}");
    }
}

/// The window scan gives the planner no partial index (issue #1971).
///
/// The head scans already test the polled queues. A queue test or a
/// constant state test lets stale statistics pick a partial index, which
/// reads the whole backlog.
#[test]
fn the_window_scan_matches_no_partial_index() {
    let sql = claim_task_query();
    let legacy = cte(sql, "legacy_candidate", "candidate");
    for seek in [
        cte(sql, "seek_candidate", "seek_held"),
        cte(sql, "seek_held", "seek_contended"),
        cte(sql, "seek_deep_candidate", "legacy_candidate"),
    ] {
        assert!(!seek.contains("WHERE queue_name = ANY($2)"), "{seek}");
        assert!(
            seek.contains("WHERE harvest_task_queue.state = (SELECT 'PENDING'::text) AND"),
            "no partial index may match the window scan: {seek}"
        );
    }
    assert!(legacy.contains("WHERE queue_name = ANY($2) AND state = 'PENDING'"));
    let heads = cte(sql, "seek_heads", "seek_bounds");
    assert_eq!(heads.matches("unnest($2::text[])").count(), 1, "{heads}");
    assert!(
        heads.contains("queue_name = ANY($2)"),
        "the pin head: {heads}"
    );
}

/// The head scans spell the index keys of `idx_harvest_tq_claim_seek`
/// (issue #1971).
///
/// Postgres matches an index expression by its text. A head predicate
/// that drifts from the index silently loses the bounded scan.
#[test]
fn claim_seek_heads_match_the_index_expression() {
    const MIGRATION: &str =
        include_str!("../../migrations/20261008042107_harvest_task_queue_claim_seek_index/up.sql");
    assert!(MIGRATION.contains(
        "(queue_name, task_type, (new_start AND attempt = 0), priority DESC, scheduled_at)"
    ));
    assert!(MIGRATION.contains("WHERE state = 'PENDING'"));
    let heads = cte(claim_task_query(), "seek_heads", "seek_bounds");
    for key in [
        "WHERE queue_name = q.name",
        "AND task_type = k.head_kind",
        "AND state = 'PENDING'",
        "AND (new_start AND attempt = 0) >= k.new_start_head \
         AND (new_start AND attempt = 0) <= k.new_start_head",
        "ORDER BY (new_start AND attempt = 0), priority DESC, scheduled_at ASC",
    ] {
        assert!(heads.contains(key), "missing {key:?} in:\n{heads}");
    }
}

/// The claim sets its planner settings for its own transaction only
/// (issue #1971).
#[test]
fn claim_plan_settings_are_transaction_scoped() {
    for setting in CLAIM_PLAN_SETTINGS_SQL.split("; ") {
        assert!(setting.starts_with("SET LOCAL "), "{setting}");
    }
    assert!(CLAIM_PLAN_SETTINGS_SQL.contains("jit = off"));
    assert!(CLAIM_PLAN_SETTINGS_SQL.contains("plan_cache_mode = force_generic_plan"));
    assert!(CLAIM_PLAN_SETTINGS_SQL.contains("enable_bitmapscan = off"));
    assert!(
        CLAIM_PLAN_SETTINGS_SQL.contains("enable_sort = off"),
        "a head scan must not sort a partial index (issue #2547)"
    );
    for setting in CLAIM_AGEING_PLAN_SETTINGS_SQL.split("; ") {
        assert!(setting.starts_with("SET LOCAL "), "{setting}");
    }
    assert!(CLAIM_AGEING_PLAN_SETTINGS_SQL.contains("jit = off"));
    assert!(CLAIM_AGEING_PLAN_SETTINGS_SQL.contains("plan_cache_mode = force_generic_plan"));
    assert!(
        !CLAIM_AGEING_PLAN_SETTINGS_SQL.contains("enable_bitmapscan"),
        "the ageing claim runs the full scan, which reads faster with bitmap scans"
    );
}

/// The ageing claim is a separate cached statement (issue #1971).
///
/// Postgres keeps a cached plan when a planner setting changes. Only a
/// different statement text gets the ageing claim its own plan.
#[test]
fn the_ageing_claim_has_its_own_statement_text() {
    let text = |ageing: bool| {
        let query = CachedClaimQuery {
            sql: claim_task_query(),
            ageing,
            worker_id: "w",
            queues: &[],
            worker_build_id: "",
            aging_secs: ageing.then_some(60),
            circuit_breaker_activities: &[],
            ineligible_activities: &[],
            fence: None,
            by_id: None,
            owned: None,
        };
        diesel::debug_query::<diesel::pg::Pg, _>(&query).to_string()
    };
    let (plain, ageing) = (text(false), text(true));
    assert!(plain.starts_with("WITH "), "{plain}");
    assert!(
        ageing.starts_with(&format!("{CLAIM_AGEING_MARKER}WITH ")),
        "{ageing}"
    );
}

/// The claim result lists every `TaskQueueItem` field (issue #1971).
///
/// The list is fixed so that a cached claim statement keeps its result
/// type. A field added to the model must be added to the list too.
///
/// The claim loads its result by name. The model selects its core
/// columns, then its extension columns (issue #2492). So the check
/// compares the two lists as sets.
#[test]
fn claim_result_columns_match_the_task_queue_item_fields() {
    use diesel::SelectableHelper;
    let select = diesel::debug_query::<diesel::pg::Pg, _>(
        &crate::schema::harvest_task_queue::table.select(TaskQueueItem::as_select()),
    )
    .to_string();
    let mut model: Vec<String> = select
        .trim_start_matches("SELECT ")
        .split(" FROM ")
        .next()
        .expect("select list")
        .split(", ")
        .map(|c| c.replace("\"harvest_task_queue\".", "").replace('"', ""))
        .collect();
    let mut listed: Vec<String> = claim_result_columns_sql!()
        .split(", ")
        .map(|c| c.trim().trim_start_matches("claimed.").to_owned())
        .collect();
    model.sort();
    listed.sort();
    assert_eq!(listed, model);
    assert!(
        claim_task_query().ends_with(concat!(
            "SELECT ",
            claim_result_columns_sql!(),
            " FROM claimed"
        )),
        "the claim must return the fixed column list"
    );
}

/// A kind-filtered claim applies its kind to every head scan too.
#[test]
fn kind_claim_query_filters_every_head_scan() {
    for kind in [TaskType::Workflow, TaskType::Activity] {
        for fenced in [false, true] {
            let sql = claim_task_query_for_kind(kind, fenced);
            let heads = cte(sql, "seek_heads", "seek_bounds");
            let kind = kind.as_str();
            for filter in [
                format!("{SEEK_HEAD_ANCHOR}AND harvest_task_queue.task_type = '{kind}' "),
                format!("{SEEK_QUEUE_HEADS_ANCHOR}AND k.head_kind = '{kind}' "),
            ] {
                assert_eq!(
                    heads.matches(&filter).count(),
                    1,
                    "missing {filter:?}; got:\n{heads}"
                );
            }
        }
    }
}

/// The per-candidate attempt query must reuse the exact production
/// concurrency-gate recheck mechanism -- one advisory lock, one fresh
/// `COUNT`, applied to a single known row.
#[test]
fn claim_batched_candidate_attempt_query_matches_the_authoritative_recheck() {
    let sql = claim_batched_candidate_attempt_query();
    assert_eq!(
        sql.matches("pg_try_advisory_xact_lock").count(),
        1,
        "exactly one advisory-lock guard, on the single candidate this \
         query targets; got:\n{sql}"
    );
    assert!(
        sql.contains(
            "SELECT COUNT(*) FROM harvest_task_queue recheck \
             WHERE recheck.concurrency_key = $3 \
               AND recheck.task_type = $5 \
               AND recheck.state = 'RUNNING' \
               AND recheck.worker_id IS NOT NULL"
        ),
        "the recheck must be the same fresh correlated COUNT the \
         single-row claim path uses, scoped to this candidate's own \
         key/task_type; got:\n{sql}"
    );
    assert!(
        sql.contains("WHERE id = $2"),
        "the claim UPDATE must target exactly the one candidate row \
         already locked by the batch fetch; got:\n{sql}"
    );
}

/// The deadline recheck must use `clock_timestamp()`, never `NOW()`.
/// `NOW()` is frozen at transaction start. So it cannot catch a
/// `schedule_to_close_at` deadline that passes in real wall-clock
/// time. That can happen while an earlier candidate in a long batch
/// search is still being tried. See the query's own doc comment for
/// the review finding this closes.
#[test]
fn claim_batched_candidate_attempt_query_rechecks_the_deadline_against_real_time() {
    let sql = claim_batched_candidate_attempt_query();
    assert!(
        sql.contains("$9::timestamptz IS NULL"),
        "the deadline recheck must be optional (schedule_to_close_at \
         defaults to NULL); got:\n{sql}"
    );
    assert!(
        sql.contains("$9::timestamptz > (SELECT ts FROM now_ts)"),
        "the deadline recheck must compare against a materialized \
         clock_timestamp() read, not NOW(), or it inherits the same \
         staleness the batch scan's own soft filter has; got:\n{sql}"
    );
    assert_eq!(
        sql.matches("clock_timestamp()").count(),
        1,
        "clock_timestamp() must appear exactly once, in the now_ts \
         CTE -- both WHERE clauses read that one materialized value, \
         or two separate volatile reads could straddle the deadline \
         instant and let the debit and the claim disagree; got:\n{sql}"
    );
    assert_eq!(
        sql.matches("SELECT ts FROM now_ts").count(),
        12,
        "every real-time read in this query -- both deadline checks, \
         started_at, last_refilled_at, the three NOW() reads \
         inside the rate-limit formula, rendered twice (SET and \
         WHERE), and the two run-deadline reads of issue #1824 -- \
         must read the SAME materialized timestamp; got:\n{sql}"
    );
}

/// Regression test for a review finding on this PR. `started_at =
/// NOW()` backdates the claim to transaction start, not to when the
/// row was actually claimed. A batch walk can spend real wall-clock
/// time probing many candidates inside one transaction, so `NOW()`
/// can be stale by the whole walk's duration. `start_to_close` and
/// `heartbeat_timeout` are measured from `started_at`, so a stale
/// stamp silently steals part of a task's timeout budget before it
/// even starts.
#[test]
fn claim_batched_candidate_attempt_query_stamps_started_at_with_real_time() {
    let sql = claim_batched_candidate_attempt_query();
    assert!(
        sql.contains("started_at = (SELECT ts FROM now_ts)"),
        "started_at must read the same materialized clock_timestamp() \
         value the deadline checks use, not the transaction-frozen \
         NOW(); got:\n{sql}"
    );
    assert!(
        !sql.contains("started_at = NOW()"),
        "started_at must never fall back to the frozen NOW(); \
         got:\n{sql}"
    );
}

/// Regression test for a review finding on this PR. `now_ts` has no
/// `FROM` clause of its own. Postgres can resolve it before
/// `rate_limit_debit` even attempts its row lock. A concurrent
/// claimer holding that lock then lets `now_ts` capture a stale,
/// pre-wait value that `rate_limit_debit`, `claimed`, and
/// `started_at` all reuse. `now_ts` must attempt the SAME lock
/// itself, so it cannot resolve before that wait is over.
#[test]
fn claim_batched_candidate_attempt_query_now_ts_waits_on_the_bucket_lock_first() {
    let sql = claim_batched_candidate_attempt_query();
    let now_ts_clause = sql
        .split("WITH now_ts AS (")
        .nth(1)
        .and_then(|rest| rest.split("rate_limit_debit AS (").next())
        .unwrap_or_default();
    assert!(
        now_ts_clause.contains("FOR UPDATE") && !now_ts_clause.contains("SKIP LOCKED"),
        "now_ts must take a blocking FOR UPDATE lock on the bucket \
         row rate_limit_debit will lock next, so its clock_timestamp() \
         read cannot resolve before that lock wait ends; got:\n{sql}"
    );
    assert!(
        now_ts_clause.contains("harvest_rate_limit_buckets b")
            && now_ts_clause.contains("b.key = $6"),
        "now_ts's forced lock must target the exact row \
         rate_limit_debit locks next, keyed by the same $6 bind; \
         got:\n{sql}"
    );
}

/// Regression test for a review finding on this PR, against the
/// `now_ts` fix above. `rate_limit_debit` never touches the bucket
/// row for a circuit-breaker-bypassed activity: its own `WHERE`
/// gates on `NOT ($7 = ANY($8))`. `now_ts`'s forced lock must gate
/// on the SAME exclusion. A bypassed claim is meant to run at full
/// speed, past rate limiting entirely. Without this, it would still
/// serialize behind an unrelated transaction holding that bucket
/// row. It could even miss its own deadline waiting on a lock its
/// own claim never needed.
#[test]
fn claim_batched_candidate_attempt_query_now_ts_skips_the_lock_for_circuit_breaker_activities() {
    let sql = claim_batched_candidate_attempt_query();
    let now_ts_clause = sql
        .split("WITH now_ts AS (")
        .nth(1)
        .and_then(|rest| rest.split("rate_limit_debit AS (").next())
        .unwrap_or_default();
    assert!(
        now_ts_clause.contains("NOT ($7 = ANY($8))"),
        "now_ts's forced lock must skip circuit-breaker-tracked \
         activities, matching rate_limit_debit's own exclusion, or a \
         bypassed claim serializes behind a lock it never needed; \
         got:\n{sql}"
    );
}

/// Regression test for a review finding on this PR, the same class
/// as the circuit-breaker gate above. `claimed` is certain to reject
/// a candidate whose build compatibility was revoked or whose
/// required capability the worker no longer has. Without this gate,
/// the forced lock still waits on an unrelated transaction's bucket
/// row first. That wait stalls the whole batch walk behind a lock
/// this claim was never going to use. It also stalls every row the
/// walk still holds `FOR UPDATE SKIP LOCKED`.
#[test]
fn claim_batched_candidate_attempt_query_now_ts_skips_the_lock_for_an_ineligible_candidate() {
    let sql = claim_batched_candidate_attempt_query();
    let now_ts_clause = sql
        .split("WITH now_ts AS (")
        .nth(1)
        .and_then(|rest| rest.split("rate_limit_debit AS (").next())
        .unwrap_or_default();
    assert!(
        now_ts_clause.contains("FROM harvest_task_queue t")
            && now_ts_clause.contains("t.id = $2")
            && now_ts_clause.contains("FROM harvest_build_compat")
            && now_ts_clause.contains("jsonb_array_elements(t.required_capabilities)"),
        "now_ts's forced lock must re-check this candidate's own \
         build-routing and capability eligibility before waiting on \
         the bucket row, the same gate claimed and rate_limit_debit \
         already apply; got:\n{sql}"
    );
}

/// Regression test for a review finding on this PR. A data-modifying
/// CTE runs even when nothing selects its result. So
/// `rate_limit_debit` must carry its own deadline recheck, not just
/// rely on `claimed`'s, or an expired-but-rate-limited candidate
/// still spends a token.
#[test]
fn claim_batched_candidate_attempt_query_gates_the_rate_limit_debit_on_the_deadline_too() {
    let sql = claim_batched_candidate_attempt_query();
    let debit_clause = sql
        .split("rate_limit_debit AS (")
        .nth(1)
        .and_then(|rest| rest.split("RETURNING b.key AS debited_key").next())
        .unwrap_or_default();
    assert!(
        debit_clause.contains("$9::timestamptz IS NULL")
            && debit_clause.contains("$9::timestamptz > (SELECT ts FROM now_ts)"),
        "the debit CTE's own WHERE must recheck the deadline, not \
         rely solely on claimed rejecting the row afterward; \
         got:\n{sql}"
    );
}

/// Regression test for a review finding on this PR. `clock_timestamp()`
/// is volatile: two separate calls in one query can return different
/// values. `rate_limit_debit` and `claimed` must read ONE materialized
/// timestamp, from the leading `now_ts` CTE. A deadline that falls
/// between two otherwise-independent reads cannot then let the debit
/// commit while the claim it was for rejects the row.
#[test]
fn claim_batched_candidate_attempt_query_shares_one_timestamp_between_debit_and_claim() {
    let sql = claim_batched_candidate_attempt_query();
    assert!(
        sql.trim_start()
            .starts_with("WITH now_ts AS ( SELECT clock_timestamp() AS ts"),
        "now_ts must be the query's first CTE, so both later writers \
         see the same already-materialized value; got:\n{sql}"
    );
}

/// The rate-limit debit/recheck formula must come from the shared
/// helper, not a fourth hand-copied literal. This query is not a
/// `const fn`. So it has no excuse to duplicate what
/// [`claim_task_query_honors_the_effective_rate_limit_override`] already
/// drift-locks for the single-row path.
#[test]
fn claim_batched_candidate_attempt_query_honors_the_effective_rate_limit_override() {
    let sql = claim_batched_candidate_attempt_query();
    let effective =
        effective_available_tokens_expr("b").replace("NOW()", "(SELECT ts FROM now_ts)");
    assert_eq!(
        sql.matches(&effective).count(),
        2,
        "the debit SET and its own WHERE re-check must both use the \
         shared formula, with every NOW() read as the post-lock \
         now_ts value; got:\n{sql}"
    );
}

/// Regression test for a review finding on this PR (P1). A long batch
/// walk can leave the transaction's own `NOW()` behind real time by
/// the time `rate_limit_debit` finally runs. Writing
/// `last_refilled_at = NOW()` can then move it BACKWARDS relative to
/// a value another, faster transaction already wrote in the
/// meantime. A later claimant reading that backward-moved timestamp
/// re-accrues tokens for an interval already accounted for,
/// exceeding the configured rate limit. `last_refilled_at` must read
/// the same post-lock `now_ts` value the available-tokens formula
/// now uses, never the frozen `NOW()`.
#[test]
fn claim_batched_candidate_attempt_query_stamps_last_refilled_at_with_real_time() {
    let sql = claim_batched_candidate_attempt_query();
    assert!(
        sql.contains("last_refilled_at = (SELECT ts FROM now_ts)"),
        "last_refilled_at must read the materialized now_ts value, \
         not the transaction-frozen NOW(); got:\n{sql}"
    );
    assert!(
        !sql.contains("last_refilled_at = NOW()"),
        "last_refilled_at must never fall back to the frozen NOW(); \
         got:\n{sql}"
    );
}

/// Issue #1805: build pinning fails closed. No claim query may let an
/// empty-`build_id` worker bypass `required_build_id`.
#[test]
fn no_claim_query_lets_an_empty_build_worker_bypass_pinning() {
    let queries = [
        ("claim_task_query", claim_task_query().to_string()),
        (
            "claim_task_query_for_kind",
            claim_task_query_for_kind(TaskType::Workflow, false).to_string(),
        ),
        (
            "build_and_capability_eligibility_predicate",
            build_and_capability_eligibility_predicate("", "harvest_task_queue.", "x"),
        ),
        (
            "claim_task_query_fenced",
            claim_task_query_fenced().to_string(),
        ),
        (
            "claim_task_batched_candidates_query",
            claim_task_batched_candidates_query().to_string(),
        ),
        (
            "claim_batched_candidate_attempt_query",
            claim_batched_candidate_attempt_query().to_string(),
        ),
    ];
    for (name, sql) in queries {
        assert!(
            !sql.contains("OR $3 = ''") && !sql.contains("OR $10 = ''"),
            "{name} must not let an empty build_id claim pinned rows"
        );
        let worker_build = if sql.contains("$10 <>") { "$10" } else { "$3" };
        assert!(
            sql.contains(&format!("OR ({worker_build} <> '' AND (")),
            "{name} must gate the build match on a non-empty worker build"
        );
    }
}

/// Regression test for a review finding on this PR. The batch scan's
/// own build-routing gate (`required_build_id`/`harvest_build_compat`)
/// only filters candidates at SCAN time. This candidate's own attempt
/// is a separate, later statement. An operator can revoke build
/// compatibility in between. This query would still claim the row
/// for a worker no longer allowed to run it, breaking the
/// replay-determinism guarantee build routing exists to protect.
/// `claimed`'s `WHERE` must re-run the SAME gate the scan
/// uses, verbatim, so a revoked candidate is rejected here too.
#[test]
fn claim_batched_candidate_attempt_query_rechecks_build_routing() {
    let sql = claim_batched_candidate_attempt_query();
    let claimed_clause = sql
        .split("claimed AS (")
        .nth(1)
        .and_then(|rest| rest.split("RETURNING harvest_task_queue.*").next())
        .unwrap_or_default();
    assert!(
        claimed_clause.contains("required_build_id IS NULL")
            && claimed_clause.contains("required_build_id = $10")
            && claimed_clause.contains("FROM harvest_build_compat")
            && claimed_clause.contains("compatible_with = harvest_task_queue.required_build_id"),
        "claimed's WHERE must re-check required_build_id against \
         $10 (worker_build_id) and harvest_build_compat, the same \
         gate the batch scan already applies; got:\n{sql}"
    );
}

/// Regression test for a review finding on this PR. The batch
/// scan's own capability-label gate (`required_capabilities`
/// against `harvest_workers.labels`) only filters at SCAN time,
/// the same class of gap as the build-routing bug above. A
/// worker's labels can change between the scan and this
/// candidate's own attempt, a separate, later statement. A
/// heartbeat refresh, or the same worker id re-registering, can
/// both do it.
/// `claimed`'s `WHERE` must re-run the same capability check the
/// scan uses. It must read the worker's current labels through a
/// fresh `worker_info` CTE, not the scan's own stale snapshot.
#[test]
fn claim_batched_candidate_attempt_query_rechecks_capability_labels() {
    let sql = claim_batched_candidate_attempt_query();
    assert!(
        sql.contains("worker_info AS ( \\") || sql.contains("worker_info AS ("),
        "the attempt query must define its own worker_info CTE, \
         reading harvest_workers.labels fresh rather than reusing \
         a stale value from the batch scan; got:\n{sql}"
    );
    let claimed_clause = sql
        .split("claimed AS (")
        .nth(1)
        .and_then(|rest| rest.split("RETURNING harvest_task_queue.*").next())
        .unwrap_or_default();
    assert!(
        claimed_clause.contains("required_capabilities IS NULL")
            && claimed_clause.contains("jsonb_array_elements(required_capabilities)")
            && claimed_clause.contains("FROM worker_info")
            && claimed_clause.contains("r.value ? 'Exact'")
            && claimed_clause.contains("r.value ? 'In'"),
        "claimed's WHERE must re-check required_capabilities against \
         a freshly-read worker_info.labels, the same gate the batch \
         scan already applies; got:\n{sql}"
    );
}

/// Regression test for a review finding on this PR, against the
/// thirteenth bug's own fix. `rate_limit_debit` is a data-modifying
/// CTE. It runs whether or not `claimed` ends up using its result
/// (the same shape as the original rate-limit-leak fix, and the
/// deadline-leak fix above). The build-routing gate was added only
/// to `claimed`'s `WHERE`, not to `rate_limit_debit`'s. A
/// candidate whose build compatibility was revoked still spends a
/// token before `claimed` rejects it. An adversarial batch of
/// revoked-build candidates sharing one rate-limited key could
/// drain far more than the documented one-token bound.
/// `rate_limit_debit`'s own `WHERE` must carry the same
/// build-routing gate too.
#[test]
fn claim_batched_candidate_attempt_query_gates_the_rate_limit_debit_on_build_routing_too() {
    let sql = claim_batched_candidate_attempt_query();
    let debit_clause = sql
        .split("rate_limit_debit AS (")
        .nth(1)
        .and_then(|rest| rest.split("claimed AS (").next())
        .unwrap_or_default();
    assert!(
        debit_clause.contains("required_build_id IS NULL")
            && debit_clause.contains("required_build_id = $10")
            && debit_clause.contains("FROM harvest_build_compat")
            && debit_clause.contains("compatible_with = "),
        "rate_limit_debit's WHERE must re-check build routing too, \
         matching claimed's own gate, or a revoked-build candidate \
         still spends a token before being rejected; got:\n{sql}"
    );
}

/// The concurrency probe must contain no rate-limit text at all. It
/// exists specifically so a rejected candidate never reaches the
/// debit -- see the query's own doc comment for the leak this
/// prevents.
#[test]
fn claim_batched_candidate_concurrency_probe_query_never_touches_rate_limiting() {
    let sql = claim_batched_candidate_concurrency_probe_query();
    assert!(
        !sql.contains("rate_limit"),
        "the probe must check concurrency only; got:\n{sql}"
    );
    assert_eq!(
        sql.matches("pg_try_advisory_xact_lock").count(),
        1,
        "exactly one advisory-lock guard; got:\n{sql}"
    );
    assert!(
        sql.contains(
            "SELECT COUNT(*) FROM harvest_task_queue recheck \
             WHERE recheck.concurrency_key = $1 \
               AND recheck.task_type = $3 \
               AND recheck.state = 'RUNNING' \
               AND recheck.worker_id IS NOT NULL"
        ),
        "the probe's recheck must match the attempt query's own \
         recheck exactly, just against $1/$3 instead of $3/$5; \
         got:\n{sql}"
    );
}

/// [`BatchedClaimConfig::default`] matches
/// `docs/assays/0005-claim-batched-seek-and-refine.md`'s own fixed
/// `B=50`, so a follow-up measurement against that report's numbers
/// compares like with like.
#[test]
fn batched_claim_config_default_matches_the_assay_batch_size() {
    let config = BatchedClaimConfig::default();
    assert_eq!(config.batch_size, 50);
    assert!(config.max_batches >= 1);
}

// ── TTL'd rate-limit override drift locks (issue #945) ──────────────────
//
// `claim_task_query` and `oldest_pending_ages_query` need the formula as
// compile-time SQL text. 2 of the 3 sites below live inside a
// `concat!`-only macro or a `pub const fn` body. Neither can call the
// runtime helper. Both now render `rate_limit_available_sql!()`, one
// macro, instead of a hand-typed copy at each site --
// `rate_limit_available_sql_matches_the_effective_available_tokens_expr`
// pins that macro to the helper. These tests stay. They mirror the
// queue-pause / activity-pause drift locks immediately above. A correct
// macro expansion is still worth asserting at its actual call sites, not
// only at its own definition.

#[test]
fn rate_limit_available_sql_matches_the_effective_available_tokens_expr() {
    assert_eq!(
        rate_limit_available_sql!(),
        effective_available_tokens_expr("b"),
        "rate_limit_available_sql! must render exactly what \
         effective_available_tokens_expr(\"b\") computes at runtime, or \
         the sites that cannot call that helper directly silently diverge \
         from it"
    );
}

#[test]
fn claim_task_query_honors_the_effective_rate_limit_override() {
    let sql = claim_task_query();
    let effective = effective_available_tokens_expr("b");
    // Six occurrences. Each candidate scan and `seek_held` has one
    // EXISTS gate (issues #1971, #2420). The rate_limit_debit CTE has
    // its SET (the debit) and its WHERE (the re-check before debiting).
    assert_eq!(
        sql.matches(&effective).count(),
        6,
        "claim_task_query must apply the effective-rate-limit formula at \
         each EXISTS gate and both halves of the rate_limit_debit CTE; \
         got:\n{sql}"
    );
}

#[test]
fn oldest_pending_ages_query_honors_the_effective_rate_limit_override() {
    assert!(
        oldest_pending_ages_query().contains(&effective_available_tokens_expr("b")),
        "oldest_pending_ages must mirror the effective-rate-limit override, \
         or the gauge reads stale post-override numbers"
    );
}

/// The Rust constant and the SQL literal name one window (issue #2339).
/// The gate text must also appear twice: once over the window and once in
/// the fallback over the whole queue.
#[test]
fn oldest_pending_ages_query_embeds_the_seek_window() {
    let sql = oldest_pending_ages_query();
    assert!(
        sql.contains(&format!("LIMIT {OLDEST_PENDING_SEEK_WINDOW} ")),
        "the seek LIMIT must equal OLDEST_PENDING_SEEK_WINDOW"
    );
    assert!(
        sql.contains(&format!("s.n >= {OLDEST_PENDING_SEEK_WINDOW} ")),
        "the fallback test must use OLDEST_PENDING_SEEK_WINDOW"
    );
    let gate = crate::queue_pause::queue_pause_anti_join("harvest_task_queue");
    assert_eq!(
        sql.matches(&gate).count(),
        2,
        "the refine step and the fallback must each carry every gate"
    );
}

// ── Bounded queue depth (issue #2356) ───────────────────────────────────

#[test]
fn add_bounded_depth_caps_the_sum_of_the_shards() {
    assert_eq!(add_bounded_depth(0, 5, 10), 5);
    assert_eq!(add_bounded_depth(4, 5, 10), 9);
    assert_eq!(add_bounded_depth(3, 0, 10), 3);
    assert_eq!(
        add_bounded_depth(6, 6, 10),
        10,
        "two shards below the cap can pass it together"
    );
    assert_eq!(add_bounded_depth(10, 10, 10), 10);
    assert_eq!(add_bounded_depth(0, u64::MAX, 10), 10);
    assert_eq!(
        add_bounded_depth(u64::MAX, u64::MAX, u32::MAX),
        u64::from(u32::MAX),
        "no step overflows"
    );
}

proptest::proptest! {
    /// The fold over the bounded shard depths is the capped total. The
    /// Verus proof covers every input. This test runs the real function.
    #[test]
    fn a_fold_of_bounded_shards_is_the_capped_total(
        counts in proptest::collection::vec(0_u64..50_000, 0..8),
        cap in 1_u32..20_000,
    ) {
        let bound = u64::from(cap);
        let gauge = counts
            .iter()
            .fold(0, |sum, &n| add_bounded_depth(sum, n.min(bound), cap));
        proptest::prop_assert_eq!(gauge, counts.iter().sum::<u64>().min(bound));
    }
}

/// The depth count turns sorts off for its own transaction only (issue
/// #2356).
#[test]
fn bounded_depth_plan_settings_are_transaction_scoped() {
    for setting in BOUNDED_DEPTH_PLAN_SETTINGS_SQL.split("; ") {
        assert!(setting.starts_with("SET LOCAL "), "{setting}");
    }
    assert!(BOUNDED_DEPTH_PLAN_SETTINGS_SQL.contains("enable_sort = off"));
}

/// The `LIMIT` sits inside the per-queue subquery. On the outer query it
/// would cap the number of queues, not the rows of each queue. The
/// `ORDER BY` keeps the scan on the index walk. The pass caps its count,
/// and one choice gates both ways to count.
#[test]
fn bounded_queue_depths_query_limits_each_queue() {
    let sql = bounded_queue_depths_query();
    assert!(sql.contains("CROSS JOIN LATERAL"), "one subquery per queue");
    assert!(
        sql.contains("ORDER BY t.scheduled_at, t.id LIMIT $2 ) bounded"),
        "an index-order LIMIT must close the per-queue subquery: {sql}"
    );
    assert!(
        sql.contains("SELECT DISTINCT queue_name FROM unnest($1::text[])"),
        "a repeated queue name must count once: {sql}"
    );
    assert!(
        sql.contains("LEAST(COUNT(*), $2)"),
        "the pass must cap its count: {sql}"
    );
    assert!(
        sql.contains("AND (SELECT chosen FROM walk)")
            && sql.contains("AND NOT (SELECT chosen FROM walk)"),
        "exactly one way to count must run: {sql}"
    );
    assert!(
        sql.contains("c.relallvisible::float8 / GREATEST(c.relpages, 1)"),
        "the choice must read the visibility map share: {sql}"
    );
    assert_eq!(
        sql.matches("AS depth").count(),
        2,
        "the poll-tick harness selects the statement by this alias"
    );
}

#[test]
fn claimable_pending_demand_query_honors_the_effective_rate_limit_override() {
    assert!(
        claimable_pending_demand_query().contains(&effective_available_tokens_expr("b")),
        "claimable_pending_demand_by_queue must mirror the effective-rate-limit \
         override, or the stranded-work sampler misreports coverage while an \
         override is active"
    );
}

// ── Dynamic per-key rate-limit bucket keys (issue #699) ─────────────────

#[test]
fn dynamic_rate_bucket_key_is_prefixed_and_namespaced_by_expr_and_value() {
    // The `input.` prefix is normalized away (issue #699 review, #6).
    let k = dynamic_rate_bucket_key("input.tenant_id", Some("acme"));
    // Each component is a self-delimiting length-tagged literal
    // (`L{len}:{value}`); `tenant_id` is 9 bytes, `acme` is 4.
    assert_eq!(k, "dyn-rate:L9:tenant_id:L4:acme");
    assert!(k.starts_with(DYNAMIC_RATE_PREFIX));
}

#[test]
fn dynamic_rate_bucket_key_normalizes_input_prefix() {
    // Both spellings resolve the same field (via `resolve_concurrency_key`),
    // so they must share one bucket.
    assert_eq!(
        dynamic_rate_bucket_key("input.tenant_id", Some("acme")),
        dynamic_rate_bucket_key("tenant_id", Some("acme")),
    );
    assert_eq!(
        dynamic_rate_bucket_key("tenant_id", Some("acme")),
        "dyn-rate:L9:tenant_id:L4:acme"
    );
}

#[test]
fn dynamic_rate_bucket_key_same_expr_and_value_is_stable() {
    assert_eq!(
        dynamic_rate_bucket_key("input.tenant_id", Some("acme")),
        dynamic_rate_bucket_key("input.tenant_id", Some("acme")),
    );
}

#[test]
fn dynamic_rate_bucket_key_different_resolved_values_differ() {
    assert_ne!(
        dynamic_rate_bucket_key("input.tenant_id", Some("acme")),
        dynamic_rate_bucket_key("input.tenant_id", Some("globex")),
    );
}

#[test]
fn dynamic_rate_bucket_key_empty_resolved_fallback_is_distinct() {
    // A legitimately-resolved empty-string tenant (`Some("")`) encodes as
    // the length-tagged literal `L0:`, distinct from a real tenant.
    let empty_tenant = dynamic_rate_bucket_key("input.tenant_id", Some(""));
    assert_eq!(empty_tenant, "dyn-rate:L9:tenant_id:L0:");
    assert_ne!(
        empty_tenant,
        dynamic_rate_bucket_key("input.tenant_id", Some("acme"))
    );
}

#[test]
fn dynamic_rate_bucket_key_none_unresolved_is_distinct_from_empty_string_tenant() {
    // Regression (issue #699): `None` must NOT share a bucket with
    // `Some("")`. `None` means the key expression could NOT be resolved
    // (missing / null / non-object input). `Some("")` is a
    // legitimately-resolved empty-string tenant. The previous
    // `.unwrap_or_default()` at the call site collapsed both onto the same
    // `L0:` bucket. That cross-throttled malformed/missing executions
    // against a real empty tenant.
    let unresolved = dynamic_rate_bucket_key("input.tenant_id", None);
    // The unresolved fallback encodes with the distinct `U` marker.
    assert_eq!(unresolved, "dyn-rate:L9:tenant_id:U");

    let empty_tenant = dynamic_rate_bucket_key("input.tenant_id", Some(""));
    assert_eq!(empty_tenant, "dyn-rate:L9:tenant_id:L0:");

    // The whole point: the two are DIFFERENT bucket keys.
    assert_ne!(
        unresolved, empty_tenant,
        "an unresolved key (None) must never share a bucket with an \
         empty-string tenant (Some(\"\"))"
    );
    // And the unresolved fallback is still distinct from a real tenant, and
    // stable across calls (one shared fallback bucket per expression).
    assert_ne!(
        unresolved,
        dynamic_rate_bucket_key("input.tenant_id", Some("acme"))
    );
    assert_eq!(unresolved, dynamic_rate_bucket_key("input.tenant_id", None));
}

#[test]
fn dynamic_rate_bucket_key_is_injective_across_colon_containing_components() {
    // Regression (issue #699): before the length-tagged encoding, a `:` in
    // `key_expr` or `resolved` could collide two distinct pairs onto one
    // bucket string. A dot-path can address a JSON key that contains `:`.
    // Both of these used to flatten to `dyn-rate:a:b:c`.
    assert_eq!(
        dynamic_rate_bucket_key("a", Some("b:c")),
        "dyn-rate:L1:a:L3:b:c"
    );
    assert_eq!(
        dynamic_rate_bucket_key("a:b", Some("c")),
        "dyn-rate:L3:a:b:L1:c"
    );
    assert_ne!(
        dynamic_rate_bucket_key("a", Some("b:c")),
        dynamic_rate_bucket_key("a:b", Some("c")),
    );
}

#[test]
fn bound_key_component_literal_never_collides_with_a_hash_encoding() {
    // Regression (issue #699): the `L`/`H` first-byte tags make the
    // literal and hash encodings disjoint. A short literal equal to the
    // string encoding of a hash must NOT collide with that hash. The old
    // `h:{digest}` hash form was itself a valid short literal. So a long
    // value with digest `D` and the literal `h:{D}` gave the same component.
    let long = "x".repeat(300);
    let hash_form = bound_key_component(&long); // `H{64hex}` (long > 256)
    assert!(
        hash_form.starts_with('H'),
        "long value must hash, got {hash_form}"
    );
    assert_eq!(
        hash_form.len(),
        65,
        "SHA-256 hash form is `H` + 64 hex chars, got {hash_form}"
    );
    // A literal whose value is exactly the hash's string encoding.
    let literal_that_equals_the_hash = hash_form.clone();
    let literal_form = bound_key_component(&literal_that_equals_the_hash);
    assert!(
        literal_form.starts_with('L'),
        "short literal must be length-tagged, got {literal_form}"
    );
    assert_ne!(
        hash_form, literal_form,
        "a literal equal to a hash's encoding must not collide with that hash"
    );
    // And the same disjointness holds end-to-end through the composite key:
    // a long resolved value (hashed) vs a short literal equal to that hash.
    let hashed = dynamic_rate_bucket_key("tenant_id", Some(&long));
    let literal = dynamic_rate_bucket_key("tenant_id", Some(&literal_that_equals_the_hash));
    assert_ne!(hashed, literal);
}

#[test]
fn rate_limit_gauge_sampler_filter_excludes_unbounded_key_families() {
    // Cardinality guard (issue #699 review, #1): the per-key gauge sampler
    // must never emit an unbounded per-tenant key as a metric label.
    assert!(RATE_LIMIT_GAUGE_SAMPLER_FILTER.contains("NOT LIKE 'dyn-rate:%'"));
    assert!(RATE_LIMIT_GAUGE_SAMPLER_FILTER.contains("NOT LIKE 'start-throttle:%'"));
}

// -----------------------------------------------------------------------
// Idle-bucket GC (issue #1127)
// -----------------------------------------------------------------------

#[test]
fn unbounded_prefixes_track_the_real_key_builders() {
    // The GC matches on these prefixes; the key BUILDERS format with
    // `DYNAMIC_RATE_PREFIX` / `THROTTLE_BUCKET_PREFIX`. Without this pin, a
    // rename of either constant would leave the sweep matching nothing in
    // production while every test still passed.
    assert_eq!(
        UNBOUNDED_RATE_LIMIT_KEY_PREFIXES,
        [
            format!("{DYNAMIC_RATE_PREFIX}:").as_str(),
            format!("{}:", crate::throttle::THROTTLE_BUCKET_PREFIX).as_str(),
        ]
    );
}

#[test]
fn real_generated_keys_classify_into_their_families() {
    // Not hand-written literals: the actual output of the two key builders,
    // whose shapes (length-prefixed segments, empty resolved keys) are not
    // obvious from the prefix alone.
    let dynamic = dynamic_rate_bucket_key("input.tenant_id", Some("acme"));
    assert_eq!(unbounded_rate_limit_key_family(&dynamic), Some("dyn-rate"));
    let dynamic_unresolved = dynamic_rate_bucket_key("input.tenant_id", None);
    assert_eq!(
        unbounded_rate_limit_key_family(&dynamic_unresolved),
        Some("dyn-rate")
    );

    let keyed = crate::throttle::bucket_key("onboarding", "acme");
    assert_eq!(
        unbounded_rate_limit_key_family(&keyed),
        Some("start-throttle")
    );
    // An unkeyed (global-per-workflow) throttle, whose resolved key is "".
    let unkeyed = crate::throttle::bucket_key("onboarding", "");
    assert_eq!(
        unbounded_rate_limit_key_family(&unkeyed),
        Some("start-throttle")
    );
}

#[test]
fn reserved_prefixes_match_the_collectable_families() {
    // The GC may only collect namespaces RESERVED against static
    // `rate_limit_key` squatting. Only worker startup re-registers a
    // static key. Collecting one strands every task enqueued in between
    // behind the fail-closed claim gate.
    assert_eq!(
        UNBOUNDED_RATE_LIMIT_KEY_PREFIXES,
        crate::builder::RESERVED_RATE_LIMIT_KEY_PREFIXES
    );
}

#[test]
fn unbounded_prefixes_carry_no_like_metacharacters() {
    // The sweep matches families with `LIKE '{prefix}%'`. A prefix
    // containing `_` or `%` would silently over-match — and over-matching
    // here means collecting a bucket family that does not re-register.
    for prefix in UNBOUNDED_RATE_LIMIT_KEY_PREFIXES {
        assert!(
            !prefix.contains('_') && !prefix.contains('%'),
            "`{prefix}` contains a LIKE metacharacter"
        );
    }
}

#[test]
fn gauge_sampler_filter_excludes_exactly_the_collectable_families() {
    // The exclusion list of the gauge sampler and the inclusion list of
    // the GC are the SAME cardinality judgement (issues #699, #1127).
    // A family in only one list grows a metric series or a table row per
    // tenant forever. The check runs in BOTH directions.
    for prefix in UNBOUNDED_RATE_LIMIT_KEY_PREFIXES {
        assert!(
            RATE_LIMIT_GAUGE_SAMPLER_FILTER.contains(&format!("NOT LIKE '{prefix}%'")),
            "gauge sampler filter must exclude the `{prefix}` family"
        );
    }
    assert_eq!(
        RATE_LIMIT_GAUGE_SAMPLER_FILTER.matches("NOT LIKE").count(),
        UNBOUNDED_RATE_LIMIT_KEY_PREFIXES.len(),
        "the gauge filter must exclude no family the GC does not collect"
    );
}

#[test]
fn unbounded_rate_limit_key_family_classifies_both_families() {
    assert_eq!(
        unbounded_rate_limit_key_family("dyn-rate:input.tenant_id:acme"),
        Some("dyn-rate")
    );
    assert_eq!(
        unbounded_rate_limit_key_family("start-throttle:onboarding:acme"),
        Some("start-throttle")
    );
}

#[test]
fn unbounded_rate_limit_key_family_rejects_bounded_static_keys() {
    // A bare activity name or static key is BOUNDED, one per registered
    // activity. Only worker startup re-registers it, so it is never
    // collectable.
    assert_eq!(unbounded_rate_limit_key_family("send_email"), None);
    assert_eq!(unbounded_rate_limit_key_family("billing.charge"), None);
    // Near-miss prefixes must not be swept up.
    assert_eq!(unbounded_rate_limit_key_family("dyn-rate"), None);
    assert_eq!(unbounded_rate_limit_key_family("start-throttler:x"), None);
}

#[test]
fn idle_bucket_sweep_sql_scopes_to_the_unbounded_families() {
    let sql = idle_rate_limit_bucket_sweep_sql();
    for prefix in UNBOUNDED_RATE_LIMIT_KEY_PREFIXES {
        assert!(
            sql.contains(&format!("b.key LIKE '{prefix}%'")),
            "sweep must be scoped to the `{prefix}` family"
        );
    }
    // Disjunction, not conjunction: `AND`-ing the families matches nothing.
    assert!(sql.contains("' OR b.key LIKE '"));
}

#[test]
fn idle_bucket_sweep_sql_guards_every_live_dependent() {
    let sql = idle_rate_limit_bucket_sweep_sql();
    // A PENDING/RUNNING task that references the bucket. The claim-time
    // gate and `try_consume_rate_limit_token` fail CLOSED on a missing
    // row, so a delete strands the task with nothing to re-register it.
    // The whole fragment, not just the table name — an `EXISTS` in place of
    // `NOT EXISTS` inverts the guard while still mentioning the table.
    assert!(sql.contains(
        "AND NOT EXISTS ( SELECT 1 FROM harvest_task_queue q WHERE q.rate_limit_key = b.key"
    ));
    assert!(
        sql.contains("q.state NOT IN ('COMPLETED', 'FAILED', 'CANCELLED')"),
        "the task anti-join must fail safe toward retaining for any \
         non-terminal (including future) task state"
    );
    // A deferred throttled start whose bucket vanished can never debit a
    // token, so it would sit deferred forever.
    assert!(sql.contains(
        "AND NOT EXISTS ( SELECT 1 FROM harvest_start_throttle s WHERE s.bucket_key = b.key"
    ));
}

#[test]
fn idle_bucket_sweep_sql_retains_operator_written_buckets() {
    let sql = idle_rate_limit_bucket_sweep_sql();
    assert!(
        sql.contains("(b.override_expires_at IS NULL OR b.override_expires_at <= NOW())"),
        "a live TTL'd pacing override (issue #945) must not be silently \
         destroyed by the GC"
    );
    assert!(
        sql.contains("b.baseline_set_at IS NULL"),
        "a permanent operator baseline (issue #332) must not be silently \
         reverted by the GC"
    );
}

#[test]
fn idle_bucket_sweep_sql_only_collects_full_buckets() {
    let sql = idle_rate_limit_bucket_sweep_sql();
    // Deleting a partially drained bucket hands out free capacity on
    // re-registration (`tokens = burst`). The fullness test must reuse the
    // SHARED override-aware expressions so it can never drift from the
    // debit math it is protecting.
    assert!(sql.contains(&format!(
        "{} >= {}",
        effective_available_tokens_expr("b"),
        effective_burst_expr("b")
    )));
}

#[test]
fn idle_bucket_sweep_sql_keys_idleness_off_the_activity_columns() {
    let sql = idle_rate_limit_bucket_sweep_sql();
    assert!(
        sql.contains(
            "GREATEST(b.last_refilled_at, b.updated_at, b.created_at, b.last_registered_at) < $1"
        ),
        "idleness must be keyed off every column that records activity: a \
         debit/refund, an operator write, a re-registration, and creation"
    );
}

#[test]
fn ensure_rate_limit_bucket_touches_only_a_stale_row() {
    // The GC skips buckets that a concurrent ensure locks. `ON CONFLICT
    // DO NOTHING` takes no lock on the existing row. So an enqueue that
    // had not committed at the sweep snapshot can be stranded behind the
    // fail-closed claim gate.
    //
    // The touch must be a CONDITIONAL `UPDATE`, never `ON CONFLICT DO
    // UPDATE`. Postgres locks the conflicting row BEFORE it evaluates the
    // `WHERE` of `DO UPDATE`. So even a no-op touch holds an exclusive row
    // lock for the whole decision transaction. That stalls a concurrent
    // debit of the bucket. A plain `UPDATE` locks only rows its
    // qualification matches, so a fresh bucket is neither written nor
    // locked.
    let sql = ensure_rate_limit_bucket_sql();
    assert!(
        !sql.contains("ON CONFLICT (key) DO UPDATE"),
        "`DO UPDATE` locks the conflicting row unconditionally"
    );
    assert!(sql.contains("ON CONFLICT (key) DO NOTHING"));
    assert!(sql.contains("UPDATE harvest_rate_limit_buckets SET last_registered_at = NOW()"));
    assert!(sql.contains("WHERE key = $1"));
    assert!(sql.contains(&format!(
        "last_registered_at < NOW() - INTERVAL '{RATE_LIMIT_BUCKET_TOUCH_INTERVAL_SECS} seconds'"
    )));
    // A pre-#1127 row has no `last_registered_at` at all and must still be
    // touchable, or it is permanently unprotected.
    assert!(sql.contains("last_registered_at IS NULL"));
    // Pacing state and the operator-facing `updated_at` are never written.
    for clobbered in [
        "tokens =",
        "refill_rate =",
        "burst =",
        "override_",
        "updated_at =",
    ] {
        assert!(
            !sql.contains(clobbered),
            "the ensure/touch must not write `{clobbered}`"
        );
    }
}

#[test]
fn the_bucket_touch_interval_is_shorter_than_the_shortest_gc_window() {
    // If a bucket could go GC-eligible without the ensure path touching
    // (and therefore locking) it, the stranding race reopens.
    assert!(
        u64::from(RATE_LIMIT_BUCKET_TOUCH_INTERVAL_SECS)
            < crate::retention::MIN_RATE_LIMIT_BUCKET_RETENTION.as_secs()
    );
}

#[test]
fn idle_bucket_sweep_sql_is_batched_and_lock_safe() {
    let sql = idle_rate_limit_bucket_sweep_sql();
    assert!(sql.contains("LIMIT $2"), "the sweep must be batched");
    assert!(
        sql.contains("FOR UPDATE SKIP LOCKED"),
        "the candidate selection must neither block a concurrent debit nor \
         collect a bucket an in-flight enqueue holds"
    );
    // `DELETE ... USING`, not `WHERE key IN (SELECT ...)`. The LIMIT
    // blocks sublink pull-up. With the IN form, the planner hashes the
    // subplan and scans the whole bucket table per batch.
    assert!(sql.contains("DELETE FROM harvest_rate_limit_buckets d USING victims v"));
    assert!(!sql.contains("WHERE key IN ("));
    assert!(
        sql.contains("RETURNING d.key"),
        "swept keys are classified in Rust"
    );
}

#[test]
fn the_dry_run_preview_shares_the_sweeps_predicates_exactly() {
    // A preview that could disagree with the sweep is worse than no
    // preview: an operator would derisk against the wrong answer.
    let predicates = idle_rate_limit_bucket_predicates();
    let preview = idle_rate_limit_bucket_preview_sql();
    let sweep = idle_rate_limit_bucket_sweep_sql();
    assert!(preview.contains(&predicates));
    assert!(sweep.contains(&predicates));
    // ...and it must not be able to modify anything.
    assert!(preview.starts_with("SELECT b.key FROM harvest_rate_limit_buckets b"));
    for mutating in ["DELETE", "UPDATE", "FOR UPDATE"] {
        assert!(
            !preview.contains(mutating),
            "the dry-run preview must not contain `{mutating}`"
        );
    }
    // BOTH shapes page by keyset over the same ordering. Otherwise the
    // preview, which deletes nothing, re-reads its first batch forever.
    // The sweep re-walks its retained prefix once per batch, and re-runs
    // the anti-joins over rows it already keeps.
    for (label, sql) in [("preview", preview.as_str()), ("sweep", sweep.as_str())] {
        assert!(
            sql.contains("AND b.key > $3"),
            "the {label} must page by keyset cursor"
        );
        assert!(
            sql.contains("ORDER BY b.key"),
            "the {label}'s cursor is only sound over that ordering"
        );
    }
    // ...and each must HAND BACK its page in that order, so the caller
    // takes the boundary from the last row. Rust compares bytewise, which
    // differs under a locale-aware collation. A boundary below the true end
    // of the page re-serves rows.
    assert!(
        preview.trim_end().ends_with("LIMIT $2"),
        "the preview's ORDER BY/LIMIT is what orders its page: {preview}"
    );
    assert!(
        sweep
            .trim_end()
            .ends_with("SELECT key FROM deleted ORDER BY key"),
        "a DELETE ... RETURNING has no defined order, so the sweep must \
         re-order its page in SQL: {sweep}"
    );
}

// -----------------------------------------------------------------------
// Terminal-task janitor (issue #1811)
// -----------------------------------------------------------------------

#[test]
fn terminal_task_states_are_the_three_terminal_states() {
    assert_eq!(TERMINAL_TASK_STATES, ["COMPLETED", "FAILED", "CANCELLED"]);
}

#[test]
fn terminal_task_predicates_never_select_a_live_row() {
    let sql = terminal_task_predicates();
    // A positive list: a future state is never deleted by default.
    assert!(sql.contains("t.state IN ('COMPLETED', 'FAILED', 'CANCELLED')"));
    assert!(!sql.contains("t.state NOT IN"));
    for live in ["'PENDING'", "'RUNNING'"] {
        assert!(!sql.contains(live), "{live} must not appear: {sql}");
    }
    assert!(sql.contains("t.completed_at < $1"));
}

#[test]
fn terminal_task_predicates_keep_a_live_fork_hold() {
    let sql = terminal_task_predicates();
    let hold = format!(
        "t.error IS DISTINCT FROM '{}'",
        crate::fork::FORK_HOLD_ERROR
    );
    assert!(sql.contains(&hold), "{sql}");
}

#[test]
fn terminal_task_predicates_keep_a_live_executions_workflow_row() {
    // `concurrency.rs` finds a live execution through its workflow row.
    let sql = terminal_task_predicates();
    assert!(sql.contains("t.task_type = 'activity'"));
    assert!(sql.contains("NOT EXISTS"));
    assert!(sql.contains("e.id = t.workflow_exec_id"));
    for state in crate::erase::TERMINAL_STATES {
        assert!(sql.contains(&format!("'{state}'")), "{state}");
    }
}

#[test]
fn terminal_task_sweep_sql_is_batched_keyset_and_lock_safe() {
    let predicates = terminal_task_predicates();
    for after_cursor in [false, true] {
        let sql = terminal_task_sweep_sql(after_cursor);
        assert!(sql.contains(&predicates));
        assert!(sql.contains("ORDER BY t.completed_at, t.id"));
        assert!(sql.contains("LIMIT $2"));
        assert!(sql.contains("FOR UPDATE OF t SKIP LOCKED"));
        assert!(sql.contains("DELETE FROM harvest_task_queue d USING victims v"));
        assert!(sql.trim_end().ends_with("ORDER BY completed_at, id"));
        assert_eq!(
            sql.contains("(t.completed_at, t.id) > ($3, $4)"),
            after_cursor,
            "only a later page carries the cursor"
        );
    }
}

#[test]
fn terminal_task_preview_shares_the_predicates_and_cannot_mutate() {
    let predicates = terminal_task_predicates();
    for after_cursor in [false, true] {
        let sql = terminal_task_preview_sql(after_cursor);
        assert!(sql.contains(&predicates));
        assert!(sql.contains("ORDER BY t.completed_at, t.id"));
        assert!(sql.trim_end().ends_with("LIMIT $2"));
        for mutating in ["DELETE", "UPDATE"] {
            assert!(!sql.contains(mutating), "preview has `{mutating}`");
        }
        assert_eq!(sql.contains("($3, $4)"), after_cursor);
    }
}

#[test]
fn terminal_task_predicates_keep_a_dead_lettered_executions_workflow_row() {
    // A DLQ redrive can revive a `FAILED` execution.
    let sql = terminal_task_predicates();
    assert!(sql.contains("FROM harvest_dead_letters dl"));
    assert!(sql.contains("dl.workflow_exec_id = t.workflow_exec_id"));
}

#[test]
fn terminal_task_sweep_batch_is_capped() {
    assert_eq!(MAX_TERMINAL_TASK_SWEEP_BATCH, 10_000);
    assert!(i64::try_from(MAX_TERMINAL_TASK_SWEEP_BATCH).is_ok());
}

#[test]
fn terminal_task_sweep_budget_matches_the_bucket_gc() {
    assert_eq!(
        MAX_TERMINAL_TASK_SWEEP_BATCHES_PER_TICK,
        MAX_RATE_LIMIT_SWEEP_BATCHES_PER_TICK
    );
}

// -----------------------------------------------------------------------
// TTL'd rate-limit / start-throttle overrides (issue #945)
// -----------------------------------------------------------------------

#[test]
fn max_pacing_override_ttl_secs_is_24_hours() {
    assert_eq!(MAX_PACING_OVERRIDE_TTL_SECS, 86_400);
}

#[test]
fn effective_refill_rate_expr_renders_a_coalesced_case_expression() {
    let rendered = effective_refill_rate_expr("b");
    assert!(rendered.starts_with("COALESCE(CASE WHEN b.override_expires_at > NOW() THEN"));
    assert!(rendered.contains("b.override_refill_rate ELSE NULL END"));
    assert!(rendered.ends_with("b.refill_rate)"));
}

#[test]
fn effective_burst_expr_renders_a_coalesced_case_expression() {
    let rendered = effective_burst_expr("b");
    assert!(rendered.starts_with("COALESCE(CASE WHEN b.override_expires_at > NOW() THEN"));
    assert!(rendered.contains("b.override_burst ELSE NULL END"));
    assert!(rendered.ends_with("b.burst)"));
}

#[test]
fn effective_available_tokens_expr_composes_burst_and_refill_rate() {
    let rendered = effective_available_tokens_expr("b");
    assert!(rendered.starts_with("LEAST("));
    // Contains both sub-expressions verbatim. Every claim-gate, debit,
    // refund and gauge SQL site relies on this drift-lock. The containment
    // assertions elsewhere fail unless each copy of the burst or accrual
    // formula is an exact substring of what these helpers render.
    assert!(rendered.contains(&effective_burst_expr("b")));
    assert!(rendered.contains(&token_accrual_expr("b")));
    assert_eq!(
        rendered,
        format!(
            "LEAST({}, b.tokens + {})",
            effective_burst_expr("b"),
            token_accrual_expr("b")
        ),
        "effective_available_tokens_expr must be exactly \
         LEAST(effective_burst, tokens + token_accrual) with no extra \
         wrapping or reordering"
    );
}

#[test]
fn token_accrual_expr_splits_accrual_at_the_override_expiry_not_the_whole_interval() {
    // The bug this formula fixes (issue #945): a naive
    // `elapsed * effective_refill_rate` applies the current rate to the
    // WHOLE elapsed interval. An override that expired partway through
    // then refills at the baseline rate for time it still throttled.
    // The fix is piecewise. Segment 1 accrues at the override's rate up to
    // the earlier of now and the expiry. Segment 2 accrues at the
    // *always-baseline* rate after that boundary, with no CASE on expiry.
    let rendered = token_accrual_expr("b");

    // With no override, the boundary of segment 1 collapses to
    // `last_refilled_at`. So segment 1 has zero duration and the interval
    // is not counted twice.
    assert!(
        rendered.contains("LEAST(COALESCE(b.override_expires_at, b.last_refilled_at), NOW())"),
        "segment 1 must be bounded by the override's expiry (or, absent \
         one, last_refilled_at) rather than the whole elapsed interval; \
         got:\n{rendered}"
    );
    assert!(
        rendered.contains("COALESCE(b.override_refill_rate, b.refill_rate)"),
        "segment 1 must accrue at the override's rate when one is set; \
         got:\n{rendered}"
    );
    // Segment 2 accrues at the plain baseline rate, NOT behind a
    // `CASE WHEN override_expires_at > NOW()`. Segment 2 is the time
    // after the override lapsed, which always used the baseline rate.
    assert!(
        rendered.ends_with("* b.refill_rate"),
        "segment 2 must accrue at the plain baseline rate with no \
         conditional wrapping; got:\n{rendered}"
    );
    // Both segments are floored at zero. A negative segment, such as an
    // override that expired before last_refilled_at, then adds nothing
    // and does not subtract from the other segment.
    assert_eq!(
        rendered.matches("GREATEST(0, EXTRACT(EPOCH FROM").count(),
        2,
        "both segments must be floored at zero via GREATEST(0, ...); \
         got:\n{rendered}"
    );
}

#[test]
fn effective_expr_helpers_qualify_by_the_given_alias() {
    // The single-table call sites (`try_consume_rate_limit_token`,
    // `refund_rate_limit_token`, `sample_rate_limit_buckets`) qualify each
    // column with the bare table name. Postgres permits that with no alias.
    let rendered = effective_available_tokens_expr("harvest_rate_limit_buckets");
    assert!(rendered.contains("harvest_rate_limit_buckets.override_expires_at"));
    assert!(rendered.contains("harvest_rate_limit_buckets.tokens"));
    assert!(rendered.contains("harvest_rate_limit_buckets.last_refilled_at"));
}

#[test]
fn resolve_effective_rate_limit_with_no_override_returns_baseline() {
    let now = Timestamp::now();
    let effective = resolve_effective_rate_limit(5.0, 10.0, None, None, None, now);
    assert_eq!(
        effective,
        EffectiveRateLimit {
            refill_rate: 5.0,
            burst: 10.0,
            override_active: false,
        }
    );
}

#[test]
fn resolve_effective_rate_limit_with_active_override_both_fields() {
    let now = Timestamp::now();
    let expires = now + SignedDuration::from_secs(60);
    let effective =
        resolve_effective_rate_limit(5.0, 10.0, Some(50.0), Some(100.0), Some(expires), now);
    assert_eq!(
        effective,
        EffectiveRateLimit {
            refill_rate: 50.0,
            burst: 100.0,
            override_active: true,
        }
    );
}

#[test]
fn resolve_effective_rate_limit_only_refill_rate_overridden_burst_falls_back() {
    let now = Timestamp::now();
    let expires = now + SignedDuration::from_secs(60);
    let effective = resolve_effective_rate_limit(5.0, 10.0, Some(50.0), None, Some(expires), now);
    assert_eq!(
        effective,
        EffectiveRateLimit {
            refill_rate: 50.0,
            burst: 10.0, // COALESCE falls through to the declared baseline
            override_active: true,
        }
    );
}

#[test]
fn resolve_effective_rate_limit_only_burst_overridden_refill_rate_falls_back() {
    let now = Timestamp::now();
    let expires = now + SignedDuration::from_secs(60);
    let effective = resolve_effective_rate_limit(5.0, 10.0, None, Some(100.0), Some(expires), now);
    assert_eq!(
        effective,
        EffectiveRateLimit {
            refill_rate: 5.0, // COALESCE falls through to the declared baseline
            burst: 100.0,
            override_active: true,
        }
    );
}

#[test]
fn resolve_effective_rate_limit_expired_override_falls_back_to_baseline() {
    let now = Timestamp::now();
    let expired = now - SignedDuration::from_secs(1);
    let effective =
        resolve_effective_rate_limit(5.0, 10.0, Some(50.0), Some(100.0), Some(expired), now);
    // Reverting needs no operator action and no background sweeper: a
    // plain `> NOW()` comparison, evaluated fresh, is enough.
    assert_eq!(
        effective,
        EffectiveRateLimit {
            refill_rate: 5.0,
            burst: 10.0,
            override_active: false,
        }
    );
}

#[test]
fn resolve_effective_rate_limit_exact_now_boundary_is_not_active() {
    // `override_expires_at == now` must NOT be considered active -- the
    // SQL renders a strict `>`, not `>=`, and this pure-Rust mirror must
    // agree exactly at the boundary.
    let now = Timestamp::now();
    let effective =
        resolve_effective_rate_limit(5.0, 10.0, Some(50.0), Some(100.0), Some(now), now);
    assert_eq!(
        effective,
        EffectiveRateLimit {
            refill_rate: 5.0,
            burst: 10.0,
            override_active: false,
        }
    );
}

#[test]
fn pacing_shards_disagree_empty_or_single_shard_never_disagrees() {
    assert!(!pacing_shards_disagree(&[]));
    assert!(!pacing_shards_disagree(&[EffectiveRateLimit {
        refill_rate: 5.0,
        burst: 10.0,
        override_active: true,
    }]));
}

#[test]
fn pacing_shards_disagree_all_inactive_agrees() {
    let a = EffectiveRateLimit {
        refill_rate: 5.0,
        burst: 10.0,
        override_active: false,
    };
    let b = EffectiveRateLimit {
        refill_rate: 5.0,
        burst: 10.0,
        override_active: false,
    };
    assert!(!pacing_shards_disagree(&[a, b]));
}

#[test]
fn pacing_shards_disagree_all_active_with_identical_effective_values_agrees() {
    let a = EffectiveRateLimit {
        refill_rate: 50.0,
        burst: 100.0,
        override_active: true,
    };
    let b = EffectiveRateLimit {
        refill_rate: 50.0,
        burst: 100.0,
        override_active: true,
    };
    assert!(!pacing_shards_disagree(&[a, b]));
}

#[test]
fn pacing_shards_disagree_active_state_mismatch_disagrees() {
    // One shard's override committed / is still live; another shard's
    // has already expired or was never written -- exactly the
    // partial-outage-recovery scenario rounds 4-5 target.
    let active = EffectiveRateLimit {
        refill_rate: 50.0,
        burst: 100.0,
        override_active: true,
    };
    let inactive = EffectiveRateLimit {
        refill_rate: 5.0,
        burst: 10.0,
        override_active: false,
    };
    assert!(pacing_shards_disagree(&[active, inactive]));
    assert!(pacing_shards_disagree(&[inactive, active]));
}

#[test]
fn pacing_shards_disagree_active_but_diverged_baseline_disagrees() {
    // Both shards carry the SAME override: refill_rate = 5.0 explicitly
    // overridden, burst left unset (falls back to baseline). But a
    // partial legacy `POST /admin/rate-limits/{key}` fan-out (issue #332)
    // left shard B's persisted BASELINE burst diverged from shard A's.
    // The raw override columns are byte-identical on both shards. Only
    // the *resolved effective* burst differs.
    let shard_a = resolve_effective_rate_limit(
        50.0,
        20.0, // baseline burst
        Some(5.0),
        None, // burst not overridden -- falls back to 20.0
        Some(Timestamp::now() + SignedDuration::from_secs(60)),
        Timestamp::now(),
    );
    let shard_b = resolve_effective_rate_limit(
        100.0,
        30.0, // diverged baseline burst
        Some(5.0),
        None, // burst not overridden -- falls back to 30.0
        Some(Timestamp::now() + SignedDuration::from_secs(60)),
        Timestamp::now(),
    );
    assert_eq!(shard_a.override_active, shard_b.override_active);
    // Raw override columns agree (both Some(5.0), None), so a comparison
    // over raw columns alone reports no disagreement. Exact f64 comparison
    // is intended. Both sides are literal baselines (20.0 vs 30.0), not
    // arithmetic results.
    #[allow(clippy::float_cmp)]
    {
        assert_ne!(shard_a.burst, shard_b.burst); // 20.0 vs 30.0
    }
    assert!(pacing_shards_disagree(&[shard_a, shard_b]));
}

#[test]
fn pacing_shards_disagree_active_but_diverged_refill_rate_disagrees() {
    let a = EffectiveRateLimit {
        refill_rate: 5.0,
        burst: 10.0,
        override_active: true,
    };
    let b = EffectiveRateLimit {
        refill_rate: 6.0, // genuinely different override value
        burst: 10.0,
        override_active: true,
    };
    assert!(pacing_shards_disagree(&[a, b]));
}

#[test]
fn pacing_shards_disagree_ignores_inactive_rows_effective_values() {
    // An inactive shard reports the declared baseline, not an override.
    // So two inactive shards with different baselines are NOT an
    // "override disagreement". Baseline consistency after a legacy POST is
    // out of scope. This check answers "is my override consistent?".
    let a = EffectiveRateLimit {
        refill_rate: 5.0,
        burst: 10.0,
        override_active: false,
    };
    let b = EffectiveRateLimit {
        refill_rate: 50.0,
        burst: 100.0,
        override_active: false,
    };
    assert!(!pacing_shards_disagree(&[a, b]));
}

#[test]
fn dynamic_rate_bucket_key_cannot_collide_with_static_or_throttle_keys() {
    // Static keys are bare activity names / user strings; throttle keys use
    // the `start-throttle:` prefix. The `dyn-rate:` prefix keeps dynamic
    // per-key buckets disjoint from both.
    let dynamic = dynamic_rate_bucket_key("input.tenant_id", Some("acme"));
    assert!(!dynamic.starts_with(crate::throttle::THROTTLE_BUCKET_PREFIX));
    assert_ne!(dynamic, "send_email"); // a bare static activity-name key
}

#[test]
fn dynamic_rate_bucket_key_bounds_oversized_resolved_value() {
    // A short value is a human-readable length-tagged literal.
    let short = dynamic_rate_bucket_key("tenant_id", Some("acme"));
    assert_eq!(short, "dyn-rate:L9:tenant_id:L4:acme");

    // A pathologically large resolved value (would blow the btree PK limit)
    // is replaced with a bounded, stable hash.
    let big = "x".repeat(5000);
    let bounded = dynamic_rate_bucket_key("tenant_id", Some(&big));
    // `dyn-rate:L9:tenant_id:H{64hex}` = 87 bytes regardless of the 5000-char
    // input — bounded far below the ~2704-byte btree PK limit.
    assert!(
        bounded.chars().count() < 128,
        "oversized resolved value must be bounded, got len {}",
        bounded.chars().count()
    );
    // The resolved component is the fixed-width hash `H{64hex}`.
    assert!(bounded.starts_with("dyn-rate:L9:tenant_id:H"));
    // Deterministic: same long value → same key.
    assert_eq!(bounded, dynamic_rate_bucket_key("tenant_id", Some(&big)));
    // Injective in practice: two distinct long values → distinct keys.
    let big2 = "y".repeat(5000);
    assert_ne!(bounded, dynamic_rate_bucket_key("tenant_id", Some(&big2)));
}

#[test]
fn dynamic_rate_bucket_key_bounds_oversized_expr_component() {
    // Regression (issue #699): an unbounded expression must not overflow
    // the btree PRIMARY KEY and abort the enqueue transaction. Examples
    // are a long dot-path or a hand-built `ActivityInfo.rate_limit_key`.
    // The expr component is now bounded/hashed too.
    let big_expr = "a".repeat(5000);
    let bounded = dynamic_rate_bucket_key(&big_expr, Some("acme"));
    // The expr component is the fixed-width hash `H{64hex}` (collision-
    // resistant SHA-256); the resolved component is the length-tagged
    // literal `L4:acme`. Recompute the expected digest via the same SHA-256.
    let expected_hex = {
        use sha2::{Digest, Sha256};
        use std::fmt::Write as _;
        let mut s = String::new();
        for b in Sha256::digest(big_expr.as_bytes()) {
            let _ = write!(s, "{b:02x}");
        }
        s
    };
    assert_eq!(bounded, format!("dyn-rate:H{expected_hex}:L4:acme"));
    assert!(bounded.starts_with("dyn-rate:H"));
    // The whole composite key is provably well under the ~2704 btree limit.
    assert!(
        bounded.len() < 2704,
        "bounded key must fit the btree PK limit, got len {}",
        bounded.len()
    );
    // Deterministic: same long expr → same key.
    assert_eq!(bounded, dynamic_rate_bucket_key(&big_expr, Some("acme")));
}

#[test]
fn dynamic_rate_bucket_key_distinct_oversized_exprs_get_distinct_keys() {
    // Two DISTINCT oversized expressions must not collapse onto one bucket
    // (they are independently validated and may declare different rps).
    let big_a = "a".repeat(5000);
    let big_b = "b".repeat(5000);
    assert_ne!(
        dynamic_rate_bucket_key(&big_a, Some("acme")),
        dynamic_rate_bucket_key(&big_b, Some("acme")),
    );
}

#[test]
fn dynamic_rate_bucket_key_is_provably_bounded_for_two_oversized_components() {
    // Both components oversized → both hashed; the whole key stays tiny and
    // well under the Postgres btree PRIMARY KEY size limit (~2704 bytes).
    let big_expr = "a".repeat(5000);
    let big_val = "x".repeat(5000);
    let key = dynamic_rate_bucket_key(&big_expr, Some(&big_val));
    assert!(
        key.len() < 530,
        "both-oversized key must be ≤ ~530 bytes, got len {}",
        key.len()
    );
}

// ── Dropped-wake fix (issue #601 CI hardening) ──────────────────────────

#[test]
fn primary_repend_workflow_task_query_targets_parked_and_elapsed_mixed_signal_rows() {
    let sql = primary_repend_workflow_task_query();
    assert!(sql.contains("SET state = 'PENDING'"));
    assert!(sql.contains("worker_id = NULL"));
    assert!(sql.contains("started_at = NULL"));
    assert!(
        sql.contains("state = 'RUNNING' AND worker_id IS NULL AND started_at IS NULL"),
        "must target genuinely parked rows",
    );
    assert!(
        sql.contains("activity_name = 'mixed_signal_suspension'"),
        "must also target an elapsed mixed-signal PENDING row (issue #383)",
    );
    assert!(
        sql.contains("timer_fires_at = NULL"),
        "a signal/child/handoff wake must clear the stale timer-provenance \
         marker (issue #1402): {sql}",
    );
    assert!(
        sql.contains("WHERE workflow_exec_id = $1 AND task_type = 'workflow' AND (CASE WHEN "),
        "the guard must stay hidden from the planner: {sql}",
    );
}

#[test]
fn wake_requested_fallback_query_targets_only_claimed_running_rows() {
    let sql = wake_requested_fallback_query();
    assert!(sql.contains("SET wake_requested = TRUE"));
    assert!(sql.contains("task_type = 'workflow'"));
    assert!(sql.contains("state = 'RUNNING'"));
    assert!(
        sql.contains("worker_id IS NOT NULL"),
        "fallback must only mark a row that is currently claimed (mid-processing), \
         never a genuinely parked or PENDING row",
    );
    assert!(
        sql.contains("WHERE workflow_exec_id = $1 AND task_type = 'workflow' AND (CASE WHEN "),
        "the guard must stay hidden from the planner: {sql}",
    );
}

#[test]
fn the_wake_due_row_read_and_owner_keys_hide_their_guards() {
    let due = already_due_workflow_task_query();
    assert!(
        due.contains(
            "workflow_exec_id = $1 AND task_type = 'workflow' \
             AND (CASE WHEN state = 'PENDING' THEN true END) AND scheduled_at <= $2"
        ),
        "{due}"
    );
    assert!(
        OWNER_KEYS_SQL.contains(
            "workflow_exec_id = ANY($1) AND task_type = 'workflow' \
             AND (CASE WHEN state = 'PENDING' THEN true END) AND scheduled_at <= NOW()"
        ),
        "{OWNER_KEYS_SQL}"
    );
}

#[test]
fn release_suspended_workflow_claim_query_returns_every_hint_column() {
    let sql = release_suspended_workflow_claim_query();
    assert!(
        sql.contains("RETURNING id, queue_name, scheduled_at, priority, task_type"),
        "the release must return the dispatch hint columns (issue #1312)"
    );
}

#[test]
fn release_suspended_workflow_claim_query_is_ownership_guarded_and_not_skip_locked() {
    let sql = release_suspended_workflow_claim_query();
    assert!(sql.contains("SET state = 'PENDING'"));
    assert!(sql.contains("worker_id = NULL"));
    assert!(sql.contains("started_at = NULL"));
    assert!(
        sql.contains("timer_fires_at = NULL"),
        "a fresh dispatch attempt must clear the stale timer-provenance \
         marker (issue #1402): {sql}",
    );
    assert!(
        sql.contains("wake_requested = FALSE"),
        "a wake that landed in the SKIP LOCKED contention window must be \
         reconciled by this release, not left set with nothing to consume it",
    );
    assert!(
        sql.contains("id = $1")
            && sql.contains("state = 'RUNNING'")
            && sql.contains("worker_id = $2")
            && sql.contains("crash_strikes = $3")
            && sql.contains("attempt = $4"),
        "must be guarded on the exact claim (worker_id, crash_strikes AND \
         attempt), as claim_still_held_for_update is (issue #1806)",
    );
    assert!(
        !sql.contains("SKIP LOCKED"),
        "must block behind a transient lock holder and reconcile against the \
         post-commit row, not skip it and report a false ownership transfer",
    );
    assert!(
        sql.contains("sticky_until = CASE"),
        "must preserve/refresh sticky affinity like a normal re-pend, not clear \
         it like the capability-miss release (this worker was never found \
         incapable, so there is no reason to stop routing to it)",
    );
    assert!(
        sql.contains("capability_misses = 0") && sql.contains("capability_miss_workers = '{}'"),
        "a release here is reached only after the handler dispatch already ran, \
         so it is unconditionally proof of capability -- like every park caller \
         except the pre-handler-lookup ingest one -- and must reset stale \
         evidence from a prior incapable worker, matching \
         park_workflow_task_sticky_query(true)'s established precedent",
    );
    assert!(
        sql.contains("crash_strikes = 0"),
        "the handler ran to a conclusion on this worker (it made no \
         replay-significant progress, but the process did not crash), so the \
         issue #367 crash streak is genuinely broken -- matching \
         release_task_for_capability_miss_query's AfterHandler phase, which \
         resets crash_strikes for the identical 'the body reached a conclusion \
         on this worker' reason (Codex review round 4 of #1182)",
    );
    assert!(
        sql.contains(
            "activity_name = CASE WHEN task_type = 'workflow' THEN NULL ELSE activity_name END"
        ),
        "activity_name must be cleared for a workflow row (already NULL, a no-op) \
         and preserved for an activity row (issue #1184, Codex review round 2): \
         this release is now also reached for an activity's ambiguous claim, and \
         clearing its handler name unconditionally would strand the released row \
         as unclaimable: {sql}",
    );
}

/// The SQL of [`take_wake_requested`] must read `wake_requested` under the
/// row lock and return the **pre-update** value, like the park queries.
/// A plain `UPDATE ... RETURNING wake_requested` returns the cleared
/// `FALSE`, and swallows every wake it exists to catch.
#[test]
fn take_wake_requested_query_captures_the_flag_before_clearing_it() {
    let sql = take_wake_requested_query();
    assert!(
        sql.contains("FOR UPDATE"),
        "must lock the row before reading wake_requested, closing the gap with \
         wake_workflow_task's fallback UPDATE",
    );
    assert!(sql.contains("SELECT id, wake_requested FROM harvest_task_queue"));
    assert!(
        sql.contains("wake_requested = FALSE"),
        "must clear the flag as part of the same statement that reads it",
    );
    assert!(
        sql.contains("RETURNING candidate.wake_requested AS had_wake_requested"),
        "must return the PRE-update value (from the candidate CTE), not the \
         just-cleared post-update value",
    );
    // Deliberately NOT filtered on `state = 'RUNNING'`, unlike the park
    // queries. It runs in the persist transaction on a row this worker
    // holds. The reschedule sub-path calls it on either side of the
    // `RUNNING` -> `PENDING` transition. The workflow scope keeps it off
    // activity tasks.
    assert!(
        sql.contains("task_type = 'workflow'"),
        "must be scoped to workflow task rows",
    );
    assert!(
        !sql.contains("state = 'RUNNING'"),
        "must NOT require RUNNING: the reschedule sub-path calls this around \
         the state transition itself",
    );
}

#[test]
fn park_workflow_task_queries_capture_wake_requested_before_clearing_it() {
    for sql in [
        park_workflow_task_query(true),
        park_workflow_task_sticky_query(true),
        park_workflow_task_query(false),
        park_workflow_task_sticky_query(false),
    ] {
        assert!(
            sql.contains("FOR UPDATE"),
            "must lock the row before reading wake_requested, closing the gap \
             with wake_workflow_task's fallback UPDATE",
        );
        assert!(sql.contains("SELECT id, wake_requested FROM harvest_task_queue"));
        assert!(
            sql.contains("wake_requested = FALSE"),
            "must clear the flag as part of the same statement that reads it",
        );
        assert!(
            sql.contains("RETURNING candidate.wake_requested AS had_wake_requested"),
            "must return the PRE-update value (from the candidate CTE), not the \
             just-cleared post-update value",
        );
        assert!(sql.contains("state = 'RUNNING'"));
    }
}

#[test]
fn park_workflow_task_sticky_query_sets_sticky_columns() {
    for sql in [
        park_workflow_task_sticky_query(true),
        park_workflow_task_sticky_query(false),
    ] {
        assert!(sql.contains("sticky_worker_id = $2"));
        assert!(sql.contains("sticky_until = NOW() + $3"));
        assert!(sql.contains("sticky_timeout = $3"));
    }
}

#[test]
fn release_worker_sticky_pins_query_touches_only_idle_unsessioned_rows() {
    let sql = release_worker_sticky_pins_query();
    assert!(sql.contains("sticky_worker_id = NULL"));
    assert!(sql.contains("sticky_until = NULL"));
    assert!(sql.contains("sticky_timeout = NULL"));
    assert!(sql.contains("WHERE sticky_worker_id = $1"));
    assert!(sql.contains("session_id IS NULL"));
    assert!(sql.contains("state = 'PENDING'"));
    assert!(sql.contains("state = 'RUNNING' AND worker_id IS NULL AND started_at IS NULL"));
}

#[test]
fn park_workflow_task_query_clears_sticky_columns() {
    for sql in [
        park_workflow_task_query(true),
        park_workflow_task_query(false),
    ] {
        assert!(sql.contains("sticky_worker_id = NULL"));
        assert!(sql.contains("sticky_until = NULL"));
        assert!(sql.contains("sticky_timeout = NULL"));
    }
}

// -----------------------------------------------------------------------
// Capability-miss release (issue #804)
// -----------------------------------------------------------------------

/// Durable inline progress moves the frontier, so the budget it carried
/// belongs to a handler the run no longer needs. Same reset the park path
/// performs, at the other point a workflow task demonstrably advances
/// (issue #804).
#[test]
fn inline_progress_reset_clears_both_capability_miss_columns() {
    let sql = reset_capability_misses_after_inline_progress_query();
    assert!(
        sql.contains("capability_misses = 0"),
        "inline progress must zero the count: {sql}"
    );
    assert!(
        sql.contains("capability_miss_workers = '{}'"),
        "clearing the count alone leaves the DISTINCT set describing the \
         frontier that is now behind us, and that set is what the primary \
         bound escalates on: {sql}"
    );
}

/// The reset may only rewrite the row this dispatch still holds. A
/// poison-pill reclaim or an operator action can take the claim
/// mid-dispatch. A refund on a row that another worker owns gives a fresh
/// budget to a frontier that never advanced.
#[test]
fn inline_progress_reset_is_guarded_on_this_workers_claim() {
    let sql = reset_capability_misses_after_inline_progress_query();
    assert!(
        sql.contains("state = 'RUNNING'"),
        "must not resurrect a budget on a row that left RUNNING: {sql}"
    );
    assert!(
        sql.contains("worker_id = $2"),
        "must not rewrite a row another worker now holds: {sql}"
    );
}

/// Retiring a frontier must NOT clear the consecutive-failure strike
/// counters (issue #804). A proposal to clear them was declined. This test
/// enforces the decline, so that it is not only argued.
///
/// A task can complete one local activity and then kill its worker. Each
/// such dispatch reaches this statement first. So a `crash_strikes = 0`
/// here would also land on the crashing dispatch.
/// `poison_pill::reclaim_orphaned_tasks` increments from the *current*
/// value of the row. The counter could then never exceed `1`. The default
/// `poison_pill_threshold` of 3 would be unreachable for poison that
/// crashes after some progress. The same holds for the timeout strike of
/// #494 and the panic strike of #782. They live off-row, but the same
/// `CapabilityMissPhase` rule gates them.
///
/// This statement only preserves the counters, never increments them, so
/// AC4 holds. Real progress clears them by the intended route, the clean
/// continuation. That fires when the body carries forward to a suspension
/// instead of stalling at a later frontier.
#[test]
fn inline_progress_reset_never_launders_a_crash_strike() {
    let sql = reset_capability_misses_after_inline_progress_query();
    assert!(
        !sql.contains("crash_strikes"),
        "retiring a frontier is not evidence about worker crashes -- the \
         crash happens AFTER it, so zeroing here caps the counter at 1 for \
         any task that crashes post-progress: {sql}"
    );
    // Belt and braces: the whole SET clause is the two capability columns,
    // so a future edit cannot sweep in other streak state.
    let set = sql
        .split("SET ")
        .nth(1)
        .and_then(|s| s.split(" WHERE").next())
        .expect("statement has a SET ... WHERE shape");
    assert_eq!(
        set.matches('=').count(),
        2,
        "the reset must assign exactly the two capability columns: {set}"
    );
}

/// A same-ID restart is explicitly supported: `workers::register_worker`
/// upserts on `worker_id` and refreshes `started_at`/`build_id`. But
/// `capability_miss_workers` stores bare IDs, so the new — possibly capable
/// — instance is indistinguishable from the old incapable one. Removing
/// exactly that ID on re-registration restores the truth (issue #804).
#[test]
fn registration_invalidates_only_that_workers_miss_evidence() {
    let sql = invalidate_capability_miss_evidence_for_worker_query();
    assert!(
        sql.contains("array_remove(capability_miss_workers, $1)"),
        "must drop exactly the re-registering ID, not clear the set -- other \
         workers' evidence is still true: {sql}"
    );
    assert!(
        sql.contains("$1 = ANY(capability_miss_workers)"),
        "must only touch rows that actually carry this ID's evidence: {sql}"
    );
    assert!(
        sql.contains("state IN ('PENDING', 'RUNNING')"),
        "must not rewrite terminal history on the startup path -- a completed \
         task is never redelivered, so its evidence cannot affect any decision, \
         and this runs inside register_worker's transaction (Codex round-35 P2): {sql}"
    );
}

/// `capability_misses` is a true historical count of releases and backs the
/// **ungated** absolute ceiling that bounds the release loop when no fleet
/// evidence is available. A worker can crash-loop on the same incapable
/// build, and it clears its own evidence on every restart. This count is
/// the only bound left for it. A decrement here makes the release loop
/// unbounded.
#[test]
fn registration_invalidation_never_refunds_the_release_budget() {
    let sql = invalidate_capability_miss_evidence_for_worker_query();
    assert!(
        !sql.contains("capability_misses"),
        "the count is historical and backs the ungated absolute ceiling; \
         only the DISTINCT-worker evidence may be invalidated: {sql}"
    );
    let set = sql
        .split("SET ")
        .nth(1)
        .and_then(|s| s.split(" WHERE").next())
        .expect("statement has a SET ... WHERE shape");
    assert_eq!(
        set.matches('=').count(),
        1,
        "invalidation must assign exactly the one evidence column: {set}"
    );
}

/// A worker observes only the queues it polls, so it may invalidate
/// evidence only on those. An unscoped statement lets a worker give a fresh
/// `AllLiveWorkersMissed` reprieve to a task on a queue it never claims from.
#[test]
fn registration_invalidation_is_scoped_to_the_workers_queues() {
    let sql = invalidate_capability_miss_evidence_for_worker_query();
    assert!(
        sql.contains("queue_name = ANY($2)"),
        "evidence invalidation must be scoped to this worker's queues: {sql}"
    );
}

/// The one writer of these columns that is deliberately NOT ownership-
/// guarded, and must stay that way (issue #804).
///
/// Stale evidence poisons the decision of a row that another worker is
/// *already processing*. That worker claimed before this restart, so its
/// snapshot still lists the old incapable instance. Adding a
/// `state = 'RUNNING' AND worker_id = ...` guard here — the reflex, since
/// every sibling writer has one — would skip exactly that row. That worker
/// would still count the old instance as incapable and terminally fail the
/// run. The read side answers the claim-vs-write race instead, through
/// `read_capability_miss_state`.
#[test]
fn registration_invalidation_must_reach_rows_under_an_active_claim() {
    let sql = invalidate_capability_miss_evidence_for_worker_query();
    assert!(
        !sql.contains("state = 'RUNNING'") && !sql.contains("worker_id"),
        "an ownership guard here would skip the claimed row whose decision \
         the stale evidence actually poisons; the race is answered by the \
         decision-time re-read instead: {sql}"
    );
}

/// The decision-time re-read must only ever return counters for a row this
/// worker still holds. Returning a foreign owner's counters would let this
/// dispatch escalate a claim it no longer has.
#[test]
fn miss_state_read_is_ownership_guarded() {
    let sql = read_capability_miss_state_query();
    assert!(
        sql.contains("state = 'RUNNING'") && sql.contains("worker_id = $2"),
        "the re-read must be scoped to this worker's own claim: {sql}"
    );
    assert!(
        sql.contains("capability_misses") && sql.contains("capability_miss_workers"),
        "both counters must be refreshed together, or the pair could \
         disagree about the same frontier: {sql}"
    );
}

/// The re-read must apply the row's counters only when they are evidence
/// about the handler this dispatch is actually stuck on (issue #804).
///
/// The comparison runs in SQL, not in the caller, so it is ATOMIC with the
/// read. The row cannot change frontier between the choice of counters and
/// the read.
#[test]
fn miss_state_read_is_keyed_to_the_frontier() {
    let sql = read_capability_miss_state_query();
    assert!(
        sql.contains("capability_miss_handler IS DISTINCT FROM $3"),
        "the read must compare the row's recorded frontier against the one \
         this dispatch is missing: {sql}"
    );
    // `IS DISTINCT FROM`, never `<>`. A NULL handler must read as a
    // mismatch, which gives a fresh budget. For a NULL left side, `<> $3`
    // is NULL, which takes neither branch.
    assert!(
        !sql.contains("capability_miss_handler <> $3")
            && !sql.contains("capability_miss_handler != $3"),
        "a plain inequality yields NULL for an unrecorded frontier, which \
         is neither arm of the CASE: {sql}"
    );
    assert!(
        sql.contains("THEN 0 ELSE capability_misses END")
            && sql.contains("THEN '{}'::text[] ELSE capability_miss_workers END"),
        "BOTH counters must be zeroed on a mismatch, or the pair would \
         disagree about which frontier it describes: {sql}"
    );
}

#[test]
fn park_queries_reset_the_capability_miss_counter() {
    // `capability_misses` counts CONSECUTIVE misses. A task that a capable
    // worker processed must start its next deploy with a full budget.
    // Parking is the main success path for a workflow task: claim, run a
    // decision cycle, then suspend. A park comes only AFTER the handler
    // lookup in `process_workflow_task` succeeds. So a park proves that a
    // capable worker handled this row.
    //
    // Without this, an execution that absorbed k misses in one deploy keeps
    // them. It escalates after only `budget - k` misses in the next deploy.
    // That fails a healthy run in a routine deploy, which issue #804
    // exists to prevent.
    for sql in [
        park_workflow_task_query(true),
        park_workflow_task_sticky_query(true),
    ] {
        assert!(
            sql.contains("capability_misses = 0"),
            "parking must reset the capability-miss budget: {sql}"
        );
        assert!(
            sql.contains("capability_miss_workers = '{}'"),
            "parking must clear the DISTINCT-worker set as well, or a task \
             a capable worker handled would keep every prior misser and \
             escalate early on the next deploy: {sql}"
        );
    }
}

#[test]
fn capability_miss_release_query_is_ownership_guarded() {
    // Check BOTH literal variants. The crash-strike flag selects between
    // two statements, and a shared clause pinned in one only can drift.
    for sql in [
        release_task_for_capability_miss_query(CapabilityMissPhase::AfterHandler),
        release_task_for_capability_miss_query(CapabilityMissPhase::BeforeHandler),
    ] {
        assert!(
            sql.contains("state = 'RUNNING'"),
            "compare-and-swap: only a still-claimed row may be released",
        );
        assert!(
            sql.contains("worker_id = $2"),
            "a worker may only ever undo its OWN claim -- a concurrent \
             poison-pill reclaim must not be clobbered",
        );
        assert!(sql.contains("id = $1"));
    }
}

/// Issue #1402: a capability-miss release hands the row to a fresh
/// dispatch attempt at the SAME wake reason. A capable peer takes
/// over; the wake reason itself does not change. It must NOT clear
/// `timer_fires_at`.
#[test]
fn capability_miss_release_query_preserves_the_timer_marker() {
    for phase in [
        CapabilityMissPhase::AfterHandler,
        CapabilityMissPhase::BeforeHandler,
        CapabilityMissPhase::DuringHandler,
    ] {
        let sql = release_task_for_capability_miss_query(phase);
        assert!(
            !sql.contains("timer_fires_at"),
            "{phase:?}: a capability-miss release must leave \
             timer_fires_at untouched: {sql}"
        );
    }
}

#[test]
fn capability_miss_release_query_restores_the_attempt_only_before_the_handler() {
    // Issue #804. `attempt` does double duty on a workflow
    // row: it is the retry budget AND the "is this the first dispatch?"
    // signal `record_workflow_started` reads. Restoring it is required when
    // nothing ran, and wrong once the start metric has already fired.
    assert!(
        release_task_for_capability_miss_query(CapabilityMissPhase::BeforeHandler)
            .contains("attempt = GREATEST(attempt - 1, 0)"),
        "claim_task does `attempt + 1`; a pre-handler miss never ran the \
         handler, so it must not consume the retry budget (AC4)",
    );
    for phase in [
        CapabilityMissPhase::DuringHandler,
        CapabilityMissPhase::AfterHandler,
    ] {
        let sql = release_task_for_capability_miss_query(phase);
        assert!(
            !sql.contains("GREATEST(attempt - 1, 0)"),
            "{phase:?}: the start metric already fired for this execution, \
             so rolling `attempt` back to 0 would make the next capable \
             claim re-emit `harvest.workflow.started`: {sql}",
        );
        // Only the `SET` list writes. The `WHERE` guard reads `attempt`
        // to identify the claim (issue #1917).
        let set_list = sql.split(" WHERE ").next().unwrap_or(sql);
        assert!(
            !set_list.contains("attempt ="),
            "{phase:?}: a post-handler release must leave `attempt` alone \
             entirely, not rewrite it to some other value: {sql}",
        );
    }
}

/// The release must report the cardinality **its own `UPDATE` produced**,
/// not the one the caller read beforehand (issue #804).
///
/// `observe_miss_and_fleet` reads `capability_miss_workers` and derives
/// `distinct_after` from that snapshot. Between that read and this `UPDATE`,
/// a peer restarting onto a capable build runs
/// `invalidate_capability_miss_evidence_for_worker`, which `array_remove`s
/// its own id from exactly these `RUNNING` rows. The `UPDATE` then appends
/// the claimant to the *post-invalidation* array. So the durable set can be
/// smaller than the snapshot predicted. `{A,B}` + claimant `C` logs as 3,
/// but `A` was invalidated first and the row holds `{B,C}`.
///
/// Only the count from the statement that wrote it is true by
/// construction, not by a timing assumption.
#[test]
fn capability_miss_release_returns_the_cardinality_it_committed() {
    for phase in [
        CapabilityMissPhase::BeforeHandler,
        CapabilityMissPhase::DuringHandler,
        CapabilityMissPhase::AfterHandler,
    ] {
        let sql = release_task_for_capability_miss_query(phase);
        assert!(
            sql.contains(
                "RETURNING COALESCE(array_length(capability_miss_workers, 1), 0) \
                 AS distinct_miss_workers"
            ),
            "{phase:?}: the release must return its own post-update \
             cardinality -- a value derived from the caller's earlier \
             snapshot silently over-reports when a peer's re-registration \
             invalidated an entry in between: {sql}",
        );
    }
}

/// A stuck-running requeue keeps `crash_strikes`, and the same worker can
/// claim the row again. Only `attempt` tells the two claims apart
/// (issue #1917).
#[test]
fn capability_miss_release_is_guarded_on_the_claim_attempt() {
    for phase in [
        CapabilityMissPhase::BeforeHandler,
        CapabilityMissPhase::DuringHandler,
        CapabilityMissPhase::AfterHandler,
    ] {
        let sql = release_task_for_capability_miss_query(phase);
        assert!(
            sql.contains("AND attempt = $6"),
            "{phase:?}: a stale release must not match a later claim of the \
             same worker with the same crash_strikes: {sql}",
        );
    }
}

/// The release must be guarded on the **claim epoch**, not just the claim's
/// worker id (issue #804).
///
/// `poison_pill::requeue_orphan` hands an orphaned row back to the pool as
/// `PENDING` / `worker_id = NULL` with `crash_strikes + 1`, and nothing
/// stops the *same* worker from winning it again. A guard keyed on
/// `(state, worker_id)` alone would match that **new** claim. A stale
/// release would then re-`PENDING` a row whose replacement handler already
/// runs. That invites a second concurrent claim and duplicate side effects.
/// It also decrements an `attempt` that belongs to the new dispatch.
///
/// `crash_strikes` is the discriminator because the requeue that creates
/// this race bumps it. The terminal escalation guard
/// ([`claim_still_held_for_update`]) keys on it for the same reason. The
/// release is the far more common path and must match.
#[test]
fn capability_miss_release_is_guarded_on_the_claim_epoch() {
    for phase in [
        CapabilityMissPhase::BeforeHandler,
        CapabilityMissPhase::DuringHandler,
        CapabilityMissPhase::AfterHandler,
    ] {
        let sql = release_task_for_capability_miss_query(phase);
        assert!(
            sql.contains("AND crash_strikes = $4"),
            "{phase:?}: a poison-pill requeue lets the SAME worker re-claim \
             the row, so `worker_id` alone does not identify the claim this \
             dispatcher holds -- releasing a live replacement claim risks a \
             concurrent second dispatch: {sql}",
        );
    }
}

/// Every phase-selected literal must keep the clauses that are not about
/// `attempt` or `crash_strikes` — three statements can drift where two
/// could.
#[test]
fn capability_miss_release_query_variants_share_every_common_clause() {
    for phase in [
        CapabilityMissPhase::BeforeHandler,
        CapabilityMissPhase::DuringHandler,
        CapabilityMissPhase::AfterHandler,
    ] {
        let sql = release_task_for_capability_miss_query(phase);
        for clause in [
            "state = 'PENDING'",
            "worker_id = NULL",
            "started_at = NULL",
            "last_heartbeat_at = NULL",
            "ELSE LEAST(capability_misses, 2147483646) + 1",
            "capability_misses = CASE",
            "capability_miss_workers = CASE",
            "capability_miss_handler = $5",
            "scheduled_at = NOW() + make_interval(secs => $3)",
            "sticky_worker_id = NULL",
            "sticky_until = NULL",
            "sticky_timeout = NULL",
            "wake_requested = FALSE",
            "activity_name = CASE WHEN task_type = 'workflow' THEN NULL ELSE activity_name END",
        ] {
            assert!(
                sql.contains(clause),
                "{phase:?} lost the shared clause `{clause}`: {sql}",
            );
        }
    }
}

#[test]
fn capability_miss_release_query_never_increments_crash_strikes() {
    for phase in [
        CapabilityMissPhase::BeforeHandler,
        CapabilityMissPhase::DuringHandler,
        CapabilityMissPhase::AfterHandler,
    ] {
        let sql = release_task_for_capability_miss_query(phase);
        assert!(
            !sql.contains("crash_strikes + 1") && !sql.contains("crash_strikes+1"),
            "AC4: crash_strikes must never be incremented by a capability \
             miss, whichever phase detected it: {sql}",
        );
    }
}

/// The release may only clear `crash_strikes` when the handler actually ran
/// (issue #804 x #367).
///
/// `crash_strikes` is issue #367's evidence that a task keeps killing the
/// worker process that runs it. A pre-/mid-handler capability miss ran
/// nothing, so it is no evidence. An incapable claim between two capable
/// crashes would reset the streak each time. In a heterogeneous fleet,
/// `poison_pill_threshold` is then never reached. The poison task then
/// crashes replacement workers indefinitely.
///
/// Scoped to the `SET` clause. The `WHERE` clause *reads* `crash_strikes`
/// as the claim-epoch discriminator
/// ([`capability_miss_release_is_guarded_on_the_claim_epoch`]). That is a
/// different concern and does not weaken this one. The invariant here is
/// that the release must not **write** the column.
#[test]
fn capability_miss_release_query_preserves_crash_strikes_for_a_pre_handler_miss() {
    let preserving = release_task_for_capability_miss_query(CapabilityMissPhase::BeforeHandler);
    let (preserving_set, _) = preserving
        .split_once(" WHERE ")
        .expect("the release statement must be guarded by a WHERE clause");
    assert!(
        !preserving_set.contains("crash_strikes"),
        "a pre-/mid-handler miss must not write the column AT ALL -- the \
         handler never ran, so this dispatch is not evidence about whether \
         the task still crashes workers: {preserving}",
    );

    let clearing = release_task_for_capability_miss_query(CapabilityMissPhase::AfterHandler);
    assert!(
        clearing.contains("crash_strikes = 0"),
        "a post-handler miss DID watch the body run to a conclusion without \
         killing this worker, so the consecutive-crash streak is genuinely \
         broken (mirrors every sibling release path): {clearing}",
    );
}

#[test]
fn capability_miss_release_query_increments_the_capability_counter() {
    // Check BOTH literal variants. The crash-strike flag selects between
    // two statements, and a shared clause pinned in one only can drift.
    for sql in [
        release_task_for_capability_miss_query(CapabilityMissPhase::AfterHandler),
        release_task_for_capability_miss_query(CapabilityMissPhase::BeforeHandler),
    ] {
        assert!(
            sql.contains("ELSE LEAST(capability_misses, 2147483646) + 1"),
            "the bounded-redelivery counter is the only counter a capability \
             miss advances (AC3/AC4), and it must SATURATE rather than raise: \
             a bare `+ 1` at i32::MAX aborts the statement, leaving the row \
             RUNNING under a live worker that orphan reclamation skips \
             (issue #804, Codex round-22 P2)",
        );
        // The saturating increment is the SAME-frontier arm. A release that
        // lands on a different handler than the row records restarts at 1.
        // It does not inherit a prior frontier's spend (issue #804). Both
        // arms are pinned, so that neither can be dropped alone.
        assert!(
            sql.contains("WHEN capability_miss_handler IS DISTINCT FROM $5 THEN 1"),
            "a miss on a NEW frontier must start its budget at 1, not \
             continue the previous frontier's count: {sql}"
        );
        assert!(
            sql.contains("WHEN capability_miss_handler IS DISTINCT FROM $5 THEN ARRAY[$2]"),
            "a miss on a NEW frontier must start a fresh distinct-worker \
             set, not inherit workers that missed a different handler: {sql}"
        );
        assert!(
            sql.contains("capability_miss_handler = $5"),
            "the release must RECORD the frontier its counters are evidence \
             about, or the next dispatch cannot tell whose they are: {sql}"
        );
    }
}

/// The distinct-worker set must grow **idempotently** (issue #804).
///
/// The budget is consumed per distinct worker. So one incapable worker
/// cannot exhaust it by winning the claim race on its own released row.
/// A blind `array_append` defeats that. The same worker adds an entry per
/// bounce, and the set grows as fast as the plain counter did.
#[test]
fn capability_miss_release_query_appends_the_worker_only_once() {
    // Check BOTH literal variants. The crash-strike flag selects between
    // two statements, and a shared clause pinned in one only can drift.
    for sql in [
        release_task_for_capability_miss_query(CapabilityMissPhase::AfterHandler),
        release_task_for_capability_miss_query(CapabilityMissPhase::BeforeHandler),
    ] {
        assert!(
            sql.contains("$2 = ANY(capability_miss_workers)"),
            "a repeat miss by the same worker must be recognised, not appended \
             again: {sql}"
        );
        assert!(
            sql.contains("array_append(capability_miss_workers, $2)"),
            "a NEW worker must be recorded so it consumes one budget unit: {sql}"
        );
        // $2 is the claiming worker id, already bound for the ownership guard.
        assert!(
            sql.contains("AND worker_id = $2"),
            "the appended id must be the SAME id the ownership guard checks, \
             or the set would record a worker that never held the claim: {sql}"
        );
    }
}

/// The pre-lookup park must preserve the miss accounting *atomically*.
///
/// `park_workflow_task` zeroes `capability_misses`. That is proof-backed
/// for every caller except the issue #779 transient-ingest-conflict
/// re-drive, which runs before the handler lookup. That caller must keep
/// the accounting. It does so by not writing those columns in the park
/// statement, never by restoring them afterwards. The park commits in
/// autocommit mode, and `process_workflow_task` opens its transaction much
/// later. Between a zeroing park and a restore, a peer can claim the row
/// and record its own miss. A capable peer can also park and reset it.
/// No single-statement merge of two whole snapshots is monotone against
/// both. Omitting the SET assignments closes the window by construction:
/// the row is never observably zeroed at all.
#[test]
fn park_preserving_capability_misses_never_writes_the_miss_columns() {
    for sql in [
        park_workflow_task_query(false),
        park_workflow_task_sticky_query(false),
    ] {
        assert!(
            !sql.contains("capability_misses"),
            "the pre-lookup park must leave the counter untouched in the \
             same statement, not zero it and restore it in a second one: {sql}"
        );
        assert!(
            !sql.contains("capability_miss_workers"),
            "the pre-lookup park must leave the distinct-misser set \
             untouched in the same statement: {sql}"
        );
        // Everything else a park does must still happen.
        assert!(sql.contains("worker_id = NULL"), "{sql}");
        assert!(sql.contains("started_at = NULL"), "{sql}");
        assert!(sql.contains("wake_requested = FALSE"), "{sql}");
    }
}

/// The release must leave the task row's `error` column **untouched**.
///
/// `error` is the failure-reporting channel for a task that ran and
/// failed. The issue #773 `/stack` surface renders it verbatim as a
/// `last_failure` on any pending activity, with `error_type: "Error"` and
/// the raw `attempt` of the row. A capability miss never ran the handler
/// AND restores `attempt` to `0`. Writing the diagnostic there fabricates a
/// failure at an otherwise-unreachable `attempt: 0`. A blameless deploy
/// skew then looks like a real application failure. It does so on the
/// surface whose runbook question is "why is this activity retrying?".
///
/// Issue #773 AC3 states the invariant directly: a never-failed pending
/// activity omits `last_failure` entirely. The operator sees the
/// diagnostic through the `tracing::info!` on release and the
/// `harvest.task.capability_miss` counter. So nothing is lost by keeping
/// it out of a column reserved for real failures.
#[test]
fn capability_miss_release_query_never_writes_the_error_column() {
    // Check BOTH literal variants. The crash-strike flag selects between
    // two statements, and a shared clause pinned in one only can drift.
    for sql in [
        release_task_for_capability_miss_query(CapabilityMissPhase::AfterHandler),
        release_task_for_capability_miss_query(CapabilityMissPhase::BeforeHandler),
    ] {
        assert!(
            !sql.contains("error ="),
            "a capability miss is not a task failure; writing `error` makes \
             /stack fabricate a last_failure at attempt 0 (issue #773 AC3): {sql}"
        );
    }
}

#[test]
fn capability_miss_release_query_unpins_sticky_so_a_peer_can_claim() {
    // Check BOTH literal variants. The crash-strike flag selects between
    // two statements, and a shared clause pinned in one only can drift.
    for sql in [
        release_task_for_capability_miss_query(CapabilityMissPhase::AfterHandler),
        release_task_for_capability_miss_query(CapabilityMissPhase::BeforeHandler),
    ] {
        // Without this, the row stays pinned to the worker that proved it
        // cannot run it. No peer can claim it, and the task bounces on one
        // worker straight to escalation.
        assert!(sql.contains("sticky_worker_id = NULL"));
        assert!(sql.contains("sticky_until = NULL"));
        assert!(sql.contains("sticky_timeout = NULL"));
    }
}

#[test]
fn capability_miss_release_query_clears_the_claim_columns() {
    // Check BOTH literal variants. The crash-strike flag selects between
    // two statements, and a shared clause pinned in one only can drift.
    for sql in [
        release_task_for_capability_miss_query(CapabilityMissPhase::AfterHandler),
        release_task_for_capability_miss_query(CapabilityMissPhase::BeforeHandler),
    ] {
        assert!(sql.contains("state = 'PENDING'"));
        assert!(sql.contains("worker_id = NULL"));
        assert!(sql.contains("started_at = NULL"));
        assert!(sql.contains("last_heartbeat_at = NULL"));
        assert!(
            sql.contains("wake_requested = FALSE"),
            "a wake captured mid-cycle must not short-circuit the backoff",
        );
    }
}

#[test]
fn capability_miss_release_query_clears_the_sentinel_on_workflow_rows_only() {
    // Check BOTH literal variants. The crash-strike flag selects between
    // two statements, and a shared clause pinned in one only can drift.
    for sql in [
        release_task_for_capability_miss_query(CapabilityMissPhase::AfterHandler),
        release_task_for_capability_miss_query(CapabilityMissPhase::BeforeHandler),
    ] {
        // A stale `mixed_signal_suspension` sentinel in the `activity_name`
        // of a WORKFLOW row lets an unrelated wake reset `scheduled_at` to
        // now and bypass the backoff (issue #603). On an ACTIVITY row,
        // `activity_name` is load-bearing and must survive the release.
        assert!(
            sql.contains(
                "activity_name = CASE WHEN task_type = 'workflow' THEN NULL ELSE activity_name END"
            ),
            "activity_name must be cleared for workflow rows and preserved for \
             activity rows: {sql}",
        );
    }
}

/// PR-review regression test (Gemini finding): `PendingRequeueChangeset`
/// must actually null out `worker_id`/`started_at`/`last_heartbeat_at` in
/// the generated SQL, not silently omit them from the `SET` clause.
/// Diesel's default `AsChangeset` treats a `None` field as "no update";
/// without `treat_none_as_null = true` this test fails with the columns
/// missing from the query entirely.
#[test]
fn pending_requeue_changeset_nulls_out_none_fields_in_generated_sql() {
    use crate::schema::harvest_task_queue::dsl;
    use diesel::debug_query;
    use diesel::pg::Pg;

    let changeset = PendingRequeueChangeset::new("some retryable error".to_string());
    let query =
        diesel::update(dsl::harvest_task_queue.filter(dsl::state.eq("RUNNING"))).set(changeset);
    let debug = debug_query::<Pg, _>(&query).to_string();

    // With `treat_none_as_null = true`, a `None` field is bound as a SQL
    // NULL parameter rather than silently omitted from the `SET` clause
    // (Diesel's default behavior). Assert both: the column is present in
    // the generated SQL text, and its bound value is `None` (SQL NULL).
    for column in ["worker_id", "started_at", "last_heartbeat_at"] {
        assert!(
            debug.contains(&format!("\"{column}\" = $")),
            "{column} must appear as a bound column in the SET clause \
             (not omitted): {debug}"
        );
    }
    assert!(
        debug.matches("None").count() >= 3,
        "worker_id/started_at/last_heartbeat_at must all bind to None (SQL NULL), \
         not be silently dropped from the query: {debug}"
    );
    assert!(debug.contains("\"state\" = "));
    assert!(debug.contains("\"crash_strikes\" = "));
    assert!(debug.contains("\"error\" = "));
    // `scheduled_at` is no longer part of this shared changeset (issue
    // #1389): each caller adds it separately, computed on Postgres's own
    // clock. See `requeue_after_panic_query_resets_and_unpins_the_task_row`.
    assert!(!debug.contains("\"scheduled_at\""));
}

/// Issue #804: the shared pending-requeue path PROVES the claiming worker
/// was capable, because it resolved and ran a handler. So the
/// consecutive-capability-miss counter resets to 0 there. `crash_strikes`
/// has the same "consecutive" semantics on this changeset.
///
/// Without the reset, the counter accumulates across healthy retries.
/// It then escalates a task with `no_capable_worker:` although every
/// claim after the first found a handler. That is the false escalation.
#[test]
fn pending_requeue_changeset_resets_the_capability_miss_counter() {
    use crate::schema::harvest_task_queue::dsl;
    use diesel::debug_query;
    use diesel::pg::Pg;

    let changeset = PendingRequeueChangeset::new("some retryable error".to_string());

    // Check the VALUE. A non-zero reset makes the counter cumulative and
    // escalates healthy runs on a later deploy. A column-presence check
    // alone survives a `0 -> 7` mutation.
    assert_eq!(
        changeset.capability_misses, 0,
        "the shared pending-requeue changeset must reset capability_misses to 0 \
         (a capable worker ran the handler)"
    );
    assert_eq!(changeset.crash_strikes, 0);

    let query =
        diesel::update(dsl::harvest_task_queue.filter(dsl::state.eq("RUNNING"))).set(changeset);
    let debug = debug_query::<Pg, _>(&query).to_string();

    assert!(
        debug.contains("\"capability_misses\" = "),
        "the reset must reach the generated SQL, not just the struct: {debug}"
    );
}

/// Issue #804: the clean-continuation path also proves capability. That is
/// `reschedule_task`, and `defer_rate_limited_task` on top of it. The
/// worker resolved a handler, then suspended cleanly or reached the
/// dispatch-time rate-limit gate. Both must reset the counter.
///
/// The false escalation this guards: worker A (no handler) releases
/// (misses = 1). Capable worker B claims but defers on a rate limit. A
/// claims again (misses = 2), and so on. After
/// `capability_miss_max_redeliveries` such rounds, the task escalates with
/// `no_capable_worker:`. Yet a capable worker claimed it on every other poll.
#[test]
fn clean_continuation_changeset_resets_crash_and_capability_counters() {
    use crate::schema::harvest_task_queue::dsl;
    use diesel::debug_query;
    use diesel::pg::Pg;

    let changeset = CleanContinuationChangeset::new(jiff::Timestamp::now());

    // Assert the VALUES, not only the columns. A column-presence check
    // misses a `0 -> n` mutation, which makes both counters cumulative.
    assert_eq!(
        changeset.capability_misses, 0,
        "capability-miss streak must reset to 0 on a clean continuation (issue #804)"
    );
    assert_eq!(
        changeset.crash_strikes, 0,
        "poison-pill streak must reset to 0 on a clean continuation (issue #367)"
    );

    let query =
        diesel::update(dsl::harvest_task_queue.filter(dsl::state.eq("RUNNING"))).set(changeset);
    let debug = debug_query::<Pg, _>(&query).to_string();

    for column in ["worker_id", "started_at", "last_heartbeat_at"] {
        assert!(
            debug.contains(&format!("\"{column}\" = $")),
            "{column} must be nulled on a clean continuation: {debug}"
        );
    }
    assert!(debug.contains("\"state\" = "), "{debug}");
    assert!(debug.contains("\"scheduled_at\" = "), "{debug}");
    assert!(
        debug.contains("\"crash_strikes\" = "),
        "poison-pill streak must reset on a clean continuation (issue #367): {debug}"
    );
    assert!(
        debug.contains("\"capability_misses\" = "),
        "capability-miss streak must reset on a clean continuation \
         (issue #804): {debug}"
    );
}

/// Issue #1402: `CleanContinuationChangeset` is shared by two callers.
/// `reschedule_task` is a genuine timer arm. `defer_rate_limited_task`
/// is a dispatch-time rate-limit deferral, never a timer arm. Only
/// `reschedule_task` adds `timer_fires_at`, as an EXTRA tuple element
/// alongside the shared changeset. The changeset itself must never
/// carry that column. Otherwise `defer_rate_limited_task` would
/// silently inherit it and stamp a stale marker on an activity row.
///
/// Real end-to-end coverage that `reschedule_task` itself stamps the
/// right value lives in a DB integration test against the real
/// function:
/// `stall_diagnosis_integration::overdue_timer_still_wins_after_a_queue_pause_resume_shift`.
/// `debug_query`'s `Display` never renders bound values. So a no-DB
/// shape test here could only ever pin the shared changeset's OWN
/// columns, not prove `reschedule_task` writes the correct value.
#[test]
fn clean_continuation_changeset_never_carries_the_timer_marker() {
    use crate::schema::harvest_task_queue::dsl;
    use diesel::debug_query;
    use diesel::pg::Pg;

    let changeset = CleanContinuationChangeset::new(jiff::Timestamp::now());
    let query =
        diesel::update(dsl::harvest_task_queue.filter(dsl::state.eq("RUNNING"))).set(changeset);
    let debug = debug_query::<Pg, _>(&query).to_string();

    assert!(
        !debug.contains("timer_fires_at"),
        "the shared changeset must not carry timer_fires_at -- only \
         reschedule_task's own call site may add it, or \
         defer_rate_limited_task would inherit it for an activity row: \
         {debug}"
    );
}

/// Issue #782: the `SET` clause of `requeue_workflow_task_after_panic` must
/// reset the shared pending-requeue columns. `state` becomes PENDING,
/// `crash_strikes` is bound so the poison-pill reclaimer never trips, and
/// `worker_id`/`started_at`/`last_heartbeat_at` are nulled. It must also
/// clear the sticky affinity, `wake_requested` and the stale
/// `activity_name`. Like the ND-block re-pend, a panicking workflow task is
/// then deferred only by `scheduled_at`, and any worker can claim it.
#[test]
fn requeue_after_panic_query_resets_and_unpins_the_task_row() {
    let changeset = PendingRequeueChangeset::new("handler panic: boom".to_string());
    let sql = workflow_backoff_sql(
        changeset,
        SignedDuration::from_secs(5),
        Some(StickyRelease::new()),
    );

    // `debug_query` emits every column as a bound parameter (`= $N`), as
    // in the `pending_requeue_changeset` shape test. The sticky and
    // activity_name columns bind `None` (SQL NULL), not a literal `NULL`.
    for column in [
        "state",
        "crash_strikes",
        "worker_id",
        "started_at",
        "last_heartbeat_at",
        "sticky_worker_id",
        "sticky_until",
        "sticky_timeout",
        "wake_requested",
        "activity_name",
        "error",
        "timer_fires_at",
    ] {
        assert!(
            sql.contains(&format!("\"{column}\" = $")),
            "{column} must appear as a bound column in the SET clause: {sql}"
        );
    }
    // `scheduled_at` is computed on Postgres's own clock (issue #1389),
    // not bound as a plain parameter.
    assert!(
        sql.contains("\"scheduled_at\" = clock_timestamp() + make_interval(secs => $"),
        "scheduled_at must be computed from Postgres's own clock: {sql}"
    );
    // The null-ing columns all bind `None` (SQL NULL): worker_id,
    // started_at, last_heartbeat_at, sticky_worker_id, sticky_until,
    // sticky_timeout, activity_name, and timer_fires_at. A panic
    // retry is not a timer wake (issue #1402). wake_requested binds
    // `false`.
    assert!(
        sql.matches("None").count() >= 8,
        "the eight null-ing columns must all bind to None (SQL NULL): {sql}"
    );
    assert!(
        sql.contains("false"),
        "wake_requested must bind to false: {sql}"
    );
    // Restricted to claimed (RUNNING) workflow rows.
    assert!(sql.contains("\"task_type\""), "{sql}");
    assert!(sql.contains("\"state\""), "{sql}");
}

/// Issue #1391: this must generate a `SET` clause that clears both
/// `wake_requested` and the stale `activity_name` sentinel. It also
/// restricts the update to `RUNNING` workflow rows. This mirrors
/// `requeue_workflow_task_after_panic`'s own pin above. A no-DB test
/// pins this so a future edit cannot silently drop either clear and
/// reopen issue #1391 or its #603 sibling.
///
/// Also pins the fix for issue #1589: `scheduled_at` must be
/// computed via Postgres's own `clock_timestamp()`, not bound as a
/// host-computed literal. A trailing worker host clock must not be
/// able to bind an already-past deadline.
#[test]
fn requeue_workflow_task_for_quota_retry_query_clears_sentinel_and_wake() {
    let changeset = PendingRequeueChangeset::new("quota exceeded".to_string());
    let sql = workflow_backoff_sql(changeset, SignedDuration::from_secs(5), None);

    for column in ["wake_requested", "activity_name", "timer_fires_at"] {
        assert!(
            sql.contains(&format!("\"{column}\" = $")),
            "{column} must appear as a bound column in the SET clause: {sql}"
        );
    }
    // `scheduled_at` is computed on Postgres's own clock (issue #1389),
    // not bound as a plain parameter.
    assert!(
        sql.contains("\"scheduled_at\" = clock_timestamp() + make_interval(secs => $"),
        "scheduled_at must be computed from Postgres's own clock: {sql}"
    );
    // activity_name and timer_fires_at (issue #1402: a quota retry is
    // not a timer wake) both bind `None` (SQL NULL); wake_requested
    // binds `false`.
    assert!(
        sql.matches("None").count() >= 2,
        "activity_name and timer_fires_at must both bind to None \
         (SQL NULL): {sql}"
    );
    assert!(
        sql.contains("false"),
        "wake_requested must bind to false: {sql}"
    );
    // scheduled_at is computed DB-side from clock_timestamp(), immune to
    // host/DB clock skew (issue #1389) -- never a Rust-computed timestamp.
    assert!(
        sql.contains("clock_timestamp() + make_interval"),
        "scheduled_at must be DB-computed, not host-computed: {sql}"
    );
    // Restricted to claimed (RUNNING) workflow rows.
    assert!(sql.contains("\"task_type\""), "{sql}");
    assert!(sql.contains("\"state\""), "{sql}");
    // `scheduled_at` is computed on Postgres's own clock (issue #1389),
    // not the host clock, mirroring the panic-retry sibling pin above.
    assert!(
        sql.contains("\"scheduled_at\" = clock_timestamp() + make_interval(secs => $"),
        "scheduled_at must be computed from Postgres's own clock: {sql}"
    );
}

// ── finish_workflow_backoff_requeue: shared tail of the three backoff
// re-pend paths (quota retry, ND-block, panic retry) ────────────────────

/// An empty `updated` batch means the `UPDATE` matched no row: the task
/// was not a claimed (`RUNNING`) workflow task. Every caller relies on
/// this exact `NotFound` message.
#[test]
fn finish_workflow_backoff_requeue_reports_not_found_on_an_empty_batch() {
    let task_id = Uuid::new_v4();

    let result = finish_workflow_backoff_requeue(task_id, Vec::new());

    assert!(
        matches!(
            result,
            Err(crate::error::HarvestError::NotFound(ref message))
                if message == &format!("task queue item {task_id} is not a running workflow task")
        ),
        "expected a NotFound error naming the task id: {result:?}"
    );
}

/// A matched row resolves to `Ok(())`. `record_pending_hint` is a no-op
/// only while no channel is installed. `crate::dispatch`'s install state
/// is process-global (issue #1431). A channel a concurrent test installs
/// could otherwise receive this synthetic hint. That would contaminate
/// the other test's assertions. This locks against the same mutex those
/// install/uninstall tests use. It clears the slots first, so the no-op
/// is guaranteed, not incidental. This test pins only the return value.
/// Hint content belongs to `crate::dispatch`.
#[cfg(feature = "testing")]
#[test]
fn finish_workflow_backoff_requeue_succeeds_on_a_matched_row() {
    let _serial = crate::dispatch::TEST_SLOT_LOCK.blocking_lock();
    crate::dispatch::uninstall_all();

    let task_id = Uuid::new_v4();
    let updated = vec![("default".to_string(), 5, Timestamp::now().into())];

    let result = finish_workflow_backoff_requeue(task_id, updated);

    assert!(
        result.is_ok(),
        "expected Ok(()) for a matched row: {result:?}"
    );
}

/// Issue #1751: every backoff path shares one `SET` builder. The shared
/// part must hold the DB-clock deadline and the three stale-marker clears.
#[test]
fn workflow_backoff_set_carries_the_shared_clears_with_or_without_sticky() {
    for sticky in [None, Some(StickyRelease::new())] {
        let changeset = PendingRequeueChangeset::new("why".to_string());
        let sql = workflow_backoff_sql(changeset, SignedDuration::from_secs(5), sticky);

        assert!(
            sql.contains("\"scheduled_at\" = clock_timestamp() + make_interval(secs => $"),
            "scheduled_at must use the DB clock: {sql}"
        );
        for column in ["wake_requested", "activity_name", "timer_fires_at"] {
            assert!(
                sql.contains(&format!("\"{column}\" = $")),
                "{column} must be cleared: {sql}"
            );
        }
    }
}

/// Issue #1751: sticky release is data, not a code fork. `None` leaves the
/// three sticky columns out of the `SET`. `Some` nulls all three.
#[test]
fn workflow_backoff_set_touches_sticky_columns_only_when_released() {
    let columns = ["sticky_worker_id", "sticky_until", "sticky_timeout"];
    let kept = workflow_backoff_sql(
        PendingRequeueChangeset::new("why".to_string()),
        SignedDuration::from_secs(5),
        None,
    );
    let released = workflow_backoff_sql(
        PendingRequeueChangeset::new("why".to_string()),
        SignedDuration::from_secs(5),
        Some(StickyRelease::new()),
    );

    for column in columns {
        assert!(
            !kept.contains(column),
            "{column} must stay untouched: {kept}"
        );
        assert!(
            released.contains(&format!("\"{column}\" = $")),
            "{column} must be released: {released}"
        );
    }
}

#[test]
fn enqueue_params_builds_correctly() {
    let params = EnqueueParams::new(
        "email-queue",
        TaskType::Activity,
        serde_json::json!({"to": "alice"}),
    );

    assert_eq!(params.queue_name, "email-queue");
    assert_eq!(params.task_type, TaskType::Activity);
    assert_eq!(params.input, serde_json::json!({"to": "alice"}));
    assert_eq!(params.priority, 0);
    assert_eq!(params.max_attempts, 3);
    assert!(params.workflow_exec_id.is_none());
    assert!(params.activity_name.is_none());
    assert!(params.heartbeat_timeout.is_none());
    assert!(params.start_to_close.is_none());
    assert!(params.schedule_to_start.is_none());
    assert!(params.retry_policy.is_none());
    assert!(params.trace_context.is_none());
}

#[test]
fn enqueue_params_with_trace_context_attaches_carrier() {
    let carrier = TraceContextCarrier::from_traceparent("00-abcd-ef01-01");
    let params = EnqueueParams::new("billing", TaskType::Workflow, serde_json::json!(null))
        .with_trace_context(carrier.clone());

    assert_eq!(params.trace_context, Some(carrier));
}

#[test]
fn task_type_display() {
    assert_eq!(TaskType::Workflow.as_str(), "workflow");
    assert_eq!(TaskType::Activity.as_str(), "activity");
    assert_eq!(format!("{}", TaskType::Workflow), "workflow");
    assert_eq!(format!("{}", TaskType::Activity), "activity");
}

#[test]
fn schedule_to_start_uses_eligibility_floor() {
    let now = Timestamp::now();

    // Immediate task: scheduled_at backdated by the skew allowance, created_at is
    // the real insert-time eligibility. Claimed instantly it must report ~0, not
    // the backdating (floor = created_at).
    let created = now;
    let immediate_scheduled = now - IMMEDIATE_SCHEDULE_SKEW_ALLOWANCE;
    assert!(
        schedule_to_start_secs(immediate_scheduled, Some(created), now) < 0.001,
        "promptly-served immediate task must not report the skew backdating"
    );

    // Immediate task that genuinely waited 10s: enqueued (created) 10s ago, with
    // scheduled_at backdated a further skew. Reports the full 10s (floor = created).
    let created_10s_ago = now - SignedDuration::from_secs(10);
    let scheduled_backdated = created_10s_ago - IMMEDIATE_SCHEDULE_SKEW_ALLOWANCE;
    let secs = schedule_to_start_secs(scheduled_backdated, Some(created_10s_ago), now);
    assert!((secs - 10.0).abs() < 0.05, "expected ~10s wait, got {secs}");

    // Delayed/retried task (issue #501 review): scheduled_at set to an explicit
    // instant 10s ago with NO backdating, created_at long before. The full 10s
    // must be reported — the prior fixed discount would have under-reported it.
    let scheduled_explicit = now - SignedDuration::from_secs(10);
    let created_long_ago = now - SignedDuration::from_secs(300);
    let delayed = schedule_to_start_secs(scheduled_explicit, Some(created_long_ago), now);
    assert!(
        (delayed - 10.0).abs() < 0.05,
        "delayed/retried task must report its full wait with no discount, got {delayed}"
    );

    // Pre-upgrade row (created_at = None) falls back to scheduled_at.
    let legacy = schedule_to_start_secs(now - SignedDuration::from_secs(7), None, now);
    assert!(
        (legacy - 7.0).abs() < 0.05,
        "None created_at must use scheduled_at, got {legacy}"
    );

    // Never negative, even if start precedes the eligibility floor.
    assert!(
        schedule_to_start_secs(
            now + SignedDuration::from_secs(1),
            Some(now - SignedDuration::from_secs(300)),
            now
        ) < f64::EPSILON
    );
}

/// `delay_secs` feeds `make_interval(secs => ...)` (issue #1389), so it
/// must convert exactly, including sub-second and zero delays.
#[test]
fn delay_secs_converts_exactly() {
    assert!((delay_secs(SignedDuration::from_secs(2)) - 2.0).abs() < f64::EPSILON);
    assert!((delay_secs(SignedDuration::from_millis(500)) - 0.5).abs() < f64::EPSILON);
    assert!((delay_secs(SignedDuration::ZERO) - 0.0).abs() < f64::EPSILON);
    assert!((delay_secs(SignedDuration::from_secs(-3)) - (-3.0)).abs() < f64::EPSILON);
}

/// `JitterPolicy::Full` can pick a sub-millisecond delay (issue #1389
/// review). Truncating to whole milliseconds would round it down to
/// zero, turning a short retry into an immediate one.
#[test]
fn delay_secs_preserves_sub_millisecond_precision() {
    assert!((delay_secs(SignedDuration::from_micros(500)) - 0.0005).abs() < f64::EPSILON);
    assert!((delay_secs(SignedDuration::from_micros(1)) - 0.000_001).abs() < f64::EPSILON);
}

#[test]
fn enqueue_params_with_overrides() {
    let mut params = EnqueueParams::new("billing", TaskType::Workflow, serde_json::json!(null));
    params.priority = 10;
    params.max_attempts = 5;
    params.workflow_exec_id = Some(Uuid::new_v4());

    assert_eq!(params.priority, 10);
    assert_eq!(params.max_attempts, 5);
    assert!(params.workflow_exec_id.is_some());
}

#[test]
fn enqueue_params_defaults_have_no_sticky_pin() {
    let params = EnqueueParams::new("default", TaskType::Workflow, serde_json::json!(null));
    assert!(params.sticky_worker_id.is_none());
    assert!(params.sticky_timeout.is_none());
}

#[test]
fn enqueue_params_with_sticky_sets_both_fields() {
    let params = EnqueueParams::new("default", TaskType::Workflow, serde_json::json!(null))
        .with_sticky("worker-42", StdDuration::from_secs(7));
    assert_eq!(params.sticky_worker_id.as_deref(), Some("worker-42"));
    assert_eq!(params.sticky_timeout, Some(StdDuration::from_secs(7)));
}

#[test]
fn sticky_hint_constructs_with_fields() {
    let hint = StickyHint::new("w1", StdDuration::from_secs(3));
    assert_eq!(hint.worker_id, "w1");
    assert_eq!(hint.timeout, StdDuration::from_secs(3));
    assert_eq!(
        hint.chrono_timeout().unwrap(),
        jiff::SignedDuration::from_secs(3)
    );
}

#[test]
fn sticky_hint_rejects_out_of_range_duration() {
    let hint = StickyHint::new("w1", StdDuration::from_secs(u64::MAX));
    assert!(
        matches!(hint.chrono_timeout(), Err(crate::error::HarvestError::Config(message)) if message == "sticky_timeout exceeds the duration range")
    );
}

#[test]
fn enqueue_params_concurrency_fields_default_to_none() {
    let params = EnqueueParams::new("default", TaskType::Activity, serde_json::json!(null));
    assert!(params.concurrency_key.is_none());
    assert!(params.max_concurrent.is_none());
}

#[test]
fn enqueue_params_schedule_to_close_at_defaults_to_none() {
    let params = EnqueueParams::new("default", TaskType::Activity, serde_json::json!(null));
    assert!(
        params.schedule_to_close_at.is_none(),
        "schedule_to_close_at must default to None (unbounded)"
    );
}

#[test]
fn enqueue_params_schedule_to_close_at_can_be_set() {
    let deadline = Timestamp::now() + SignedDuration::from_secs(300);
    let mut params = EnqueueParams::new("default", TaskType::Activity, serde_json::json!(null));
    params.schedule_to_close_at = Some(deadline);
    assert_eq!(params.schedule_to_close_at, Some(deadline));
}

#[test]
fn enqueue_params_concurrency_fields_set_manually() {
    let mut params = EnqueueParams::new("default", TaskType::Activity, serde_json::json!(null));
    params.concurrency_key = Some("stripe".to_string());
    params.max_concurrent = Some(5);
    assert_eq!(params.concurrency_key.as_deref(), Some("stripe"));
    assert_eq!(params.max_concurrent, Some(5));
}

/// Pins [`NEW_TASK_QUEUE_ITEM_COLUMNS`], and therefore
/// [`ROWS_PER_INSERT_CHUNK`], to `NewTaskQueueItem`'s real field count,
/// by exhaustive destructure. Adding, removing, or renaming a field
/// breaks this match at compile time. The constant must be updated
/// too, so `enqueue_batch`'s chunk size cannot silently drift out of
/// sync with the row width it is meant to bound.
#[test]
fn new_task_queue_item_column_count_matches_the_constant() {
    let sample = NewTaskQueueItem {
        id: Uuid::nil(),
        queue_name: "q",
        task_type: "activity",
        workflow_exec_id: None,
        activity_name: None,
        activity_id: None,
        input: serde_json::Value::Null.into(),
        priority: 0,
        max_attempts: 1,
        scheduled_at: Timestamp::now(),
        heartbeat_timeout: None,
        start_to_close: None,
        schedule_to_start: None,
        retry_policy: None,
        heartbeat_details: None,
        sticky_worker_id: None,
        sticky_until: None,
        sticky_timeout: None,
        trace_context: None,
        concurrency_key: None,
        concurrency_cap: None,
        required_build_id: None,
        rate_limit_key: None,
        schedule_to_close_at: None,
        required_capabilities: None,
        context_headers: None,
        session_id: None,
        new_start: false,
        fairness_key: None,
        decision_partition: None,
    };
    let NewTaskQueueItem {
        id: _,
        queue_name: _,
        task_type: _,
        workflow_exec_id: _,
        activity_name: _,
        activity_id: _,
        input: _,
        priority: _,
        max_attempts: _,
        scheduled_at: _,
        heartbeat_timeout: _,
        start_to_close: _,
        schedule_to_start: _,
        retry_policy: _,
        heartbeat_details: _,
        sticky_worker_id: _,
        sticky_until: _,
        sticky_timeout: _,
        trace_context: _,
        concurrency_key: _,
        concurrency_cap: _,
        required_build_id: _,
        rate_limit_key: _,
        schedule_to_close_at: _,
        required_capabilities: _,
        context_headers: _,
        session_id: _,
        new_start: _,
        fairness_key: _,
        decision_partition: _,
    } = sample;
    // The field destructure above is the compile-time proof that
    // NEW_TASK_QUEUE_ITEM_COLUMNS counts every field. This const block
    // is a second, independent compile-time check: the chunk size
    // computed from that count never crosses Postgres's ceiling.
    const {
        assert!(NEW_TASK_QUEUE_ITEM_COLUMNS == 30);
        assert!(ROWS_PER_INSERT_CHUNK * NEW_TASK_QUEUE_ITEM_COLUMNS <= POSTGRES_MAX_BIND_PARAMS);
    }
}

/// A "normal" 200-row fan-out of near-max-size inputs must split into
/// many small chunks, not land in one. Pure and synchronous -- no
/// database, no clone beyond what the test fixture itself builds.
///
/// This is the direct regression test for the byte-unaware chunking
/// bug. `ROWS_PER_INSERT_CHUNK` alone (~2,427 rows) would have put
/// all 200 of these rows in a single chunk. That reproduces the
/// original ~400 MiB-peak problem for an entirely ordinary fan-out
/// width, not just an extreme one.
#[test]
fn chunk_bounds_splits_near_max_size_inputs_into_many_small_chunks() {
    let near_max_bytes = usize::try_from(crate::builder::DEFAULT_MAX_ACTIVITY_INPUT_BYTES)
        .expect("2 MiB fits in usize");
    let params: Vec<EnqueueParams> = (0..200)
        .map(|_| {
            let payload = "x".repeat(near_max_bytes);
            EnqueueParams::new("default", TaskType::Activity, serde_json::json!(payload))
        })
        .collect();

    let bounds = compute_chunk_bounds(&params);

    assert!(
        bounds.len() > 10,
        "200 near-max-size rows must split into many small chunks, got {} chunk(s)",
        bounds.len()
    );

    // The size assertion. Each chunk's own summed payload is the
    // actual peak `enqueue_batch` would clone for that one chunk. It
    // must stay within the budget, plus at most one row's slack -- a
    // chunk always carries at least one row, even an over-budget one.
    for &(start, end) in &bounds {
        let row_sizes: Vec<usize> = params[start..end]
            .iter()
            .map(enqueue_params_payload_bytes)
            .collect();
        let chunk_payload: usize = row_sizes.iter().sum();
        let largest_row = row_sizes.iter().copied().max().unwrap_or(0);
        assert!(
            chunk_payload <= MAX_CHUNK_PAYLOAD_BYTES + largest_row,
            "chunk [{start}, {end}) carries {chunk_payload} bytes, over the \
             {MAX_CHUNK_PAYLOAD_BYTES}-byte budget by more than one row's allowance"
        );
    }

    // Coverage: every row falls into exactly one chunk, in order, no
    // gaps and no overlap.
    let mut next_expected = 0;
    for &(start, end) in &bounds {
        assert_eq!(
            start, next_expected,
            "chunks must be contiguous, no gap or overlap"
        );
        assert!(end > start, "a chunk must never be empty");
        next_expected = end;
    }
    assert_eq!(next_expected, params.len(), "every row must be covered");
}

/// A batch of many small-payload rows, the ordinary case, must still
/// fill chunks up to the row-count ceiling. The byte budget must not
/// needlessly fragment it. Confirms the byte bound does not regress
/// the common case the row bound alone already served well.
#[test]
fn chunk_bounds_batches_small_payloads_up_to_the_row_ceiling() {
    const N: usize = 5_000;
    let params: Vec<EnqueueParams> = (0..N)
        .map(|i| EnqueueParams::new("default", TaskType::Activity, serde_json::json!({"i": i})))
        .collect();

    let bounds = compute_chunk_bounds(&params);

    let expected_chunks = N.div_ceil(ROWS_PER_INSERT_CHUNK);
    assert_eq!(
        bounds.len(),
        expected_chunks,
        "5,000 tiny rows must land in exactly ceil(n / {ROWS_PER_INSERT_CHUNK}) chunks, \
         the row ceiling alone -- the byte budget must not fragment them further"
    );
    // Every full-size chunk hits exactly the row ceiling; only the
    // last chunk is the remainder. Proves the byte budget never cuts
    // a chunk short for small payloads.
    for &(start, end) in &bounds[..bounds.len() - 1] {
        assert_eq!(end - start, ROWS_PER_INSERT_CHUNK);
    }
    assert_eq!(
        bounds.last(),
        Some(&((expected_chunks - 1) * ROWS_PER_INSERT_CHUNK, N))
    );
}

fn demand(
    queue: &str,
    caps: Option<serde_json::Value>,
    activity: Option<&str>,
) -> ClaimablePendingDemand {
    ClaimablePendingDemand {
        queue_name: queue.to_string(),
        required_capabilities: caps,
        required_build_id: None,
        sticky_owner: None,
        activity_name: activity.map(str::to_string),
        count: 1,
    }
}

#[test]
fn apply_activity_requirements_backfills_unsnapshotted_rows() {
    let gpu = serde_json::json!([{"Exact": {"key": "gpu", "value": "true"}}]);
    let mut reqs = std::collections::HashMap::new();
    reqs.insert("render".to_string(), gpu.clone());

    let mut demands = vec![
        // NULL caps + activity has requires → back-filled.
        demand("default", None, Some("render")),
        // NULL caps + activity has no requires → untouched.
        demand("default", None, Some("plain")),
        // NULL caps + no activity (workflow task) → untouched.
        demand("default", None, None),
    ];
    apply_activity_requirements(&mut demands, &reqs);

    assert_eq!(demands[0].required_capabilities, Some(gpu));
    assert_eq!(demands[1].required_capabilities, None);
    assert_eq!(demands[2].required_capabilities, None);
}

#[test]
fn apply_activity_requirements_keeps_existing_snapshot() {
    // A row that already snapshotted its capabilities must not be overwritten
    // by the registered requires (the snapshot is authoritative).
    let snapshot = serde_json::json!([{"Exact": {"key": "zone", "value": "eu"}}]);
    let registered = serde_json::json!([{"Exact": {"key": "gpu", "value": "true"}}]);
    let mut reqs = std::collections::HashMap::new();
    reqs.insert("render".to_string(), registered);

    let mut demands = vec![demand("default", Some(snapshot.clone()), Some("render"))];
    apply_activity_requirements(&mut demands, &reqs);

    assert_eq!(demands[0].required_capabilities, Some(snapshot));
}

#[test]
fn apply_activity_requirements_empty_map_is_noop() {
    let mut demands = vec![demand("default", None, Some("render"))];
    apply_activity_requirements(&mut demands, &std::collections::HashMap::new());
    assert_eq!(demands[0].required_capabilities, None);
}

// -----------------------------------------------------------------------
// Dispatch channel (issue #1312)
// -----------------------------------------------------------------------

/// The gates the by-id claim must keep, one distinctive fragment each.
const CLAIM_GATES: &[&str] = &[
    "AND NOT (harvest_task_queue.queue_name = ANY(paused_queues.names))",
    "schedule_to_close_at IS NULL",
    "sticky_worker_id IS NULL",
    "session_id IS NULL",
    "concurrency_key IS NULL",
    "required_build_id IS NULL",
    "AND e.state = 'PAUSED'",
    "OR NOT (activity_name = ANY($6))",
    "WHERE left(marked, 1) = chr(1)",
    "OR NOT (activity_name = ANY(paused_activities.names))",
    "required_capabilities IS NULL",
    "rate_limit_key IS NULL",
    "AND state = 'PENDING'",
    "AND scheduled_at <= NOW()",
    "LIMIT 1 FOR UPDATE SKIP LOCKED",
];

#[test]
fn by_id_claim_query_is_the_base_query_plus_exactly_two_predicates() {
    let base = claim_task_full_scan_query();
    let by_id = claim_task_by_id_query();
    let candidate_predicate = "AND harvest_task_queue.id = $7 ";
    let keys_predicate = "AND id = $7 ";

    assert_eq!(by_id.matches(candidate_predicate).count(), 1);
    assert_eq!(by_id.matches(keys_predicate).count(), 1);
    assert_eq!(
        by_id
            .replace(candidate_predicate, "")
            .replace(keys_predicate, "")
            .replace(BY_ID_STATE_GUARD, BY_ID_STATE_ANCHOR),
        base,
        "the by-id query must differ from the full-scan form by two predicates and the guard only"
    );
    assert!(
        !by_id.contains("seek_heads"),
        "a by-id claim names one row and needs no seek window"
    );
}

/// The state gate stays in its row guard. The test reads it plain.
#[test]
fn by_id_claim_query_keeps_every_gate() {
    let by_id = claim_task_by_id_query().replace(BY_ID_STATE_GUARD, BY_ID_STATE_ANCHOR);
    for gate in CLAIM_GATES {
        assert!(by_id.contains(gate), "by-id claim query dropped: {gate}");
    }
}

#[test]
fn fenced_by_id_claim_query_keeps_every_gate_and_the_fence() {
    let fenced = claim_task_by_id_query_fenced().replace(BY_ID_STATE_GUARD, BY_ID_STATE_ANCHOR);
    for gate in CLAIM_GATES {
        assert!(
            fenced.contains(gate),
            "fenced by-id claim query dropped: {gate}"
        );
    }
    assert!(fenced.contains("FROM harvest_shard_generation"));
    assert!(fenced.contains("unnest($7::int4[], $8::int8[])"));
    assert!(fenced.contains("CROSS JOIN worker_info CROSS JOIN fence "));
}

#[test]
fn fenced_by_id_claim_query_is_the_fenced_query_plus_exactly_two_predicates() {
    let candidate_predicate = "AND harvest_task_queue.id = $9 ";
    let keys_predicate = "AND id = $9 ";
    let fenced = claim_task_by_id_query_fenced();

    assert_eq!(fenced.matches(candidate_predicate).count(), 1);
    assert_eq!(fenced.matches(keys_predicate).count(), 1);
    assert_eq!(
        fenced
            .replace(candidate_predicate, "")
            .replace(keys_predicate, "")
            .replace(BY_ID_STATE_GUARD, BY_ID_STATE_ANCHOR),
        splice_dr_fence(claim_task_full_scan_query(), "$7", "$8", 1)
    );
}

/// Each scan of a one-row claim hides its state test. The plan then
/// reads a full index after an idle analyze. `row_guard_plan_db_tests`
/// checks the plan.
#[test]
fn every_one_row_claim_hides_the_state_test_of_both_scans() {
    let guard = "AND (CASE WHEN state = 'PENDING' THEN true END) ";
    for (sql, id) in [
        (claim_task_by_id_query(), "id = $7 "),
        (claim_task_by_id_query_fenced(), "id = $9 "),
        (owned_claim_by_id_query(false), "id = $7 "),
        (owned_claim_by_id_query(true), "id = $9 "),
        (
            owned_claim_by_execution_query(false),
            "workflow_exec_id = $7 ",
        ),
        (
            owned_claim_by_execution_query(true),
            "workflow_exec_id = $9 ",
        ),
    ] {
        assert_eq!(sql.matches(guard).count(), 2, "{sql}");
        assert!(!sql.contains(BY_ID_STATE_ANCHOR), "{sql}");
        for (start, end) in [
            (
                "concurrency_pending_keys AS",
                "concurrency_running_counts AS",
            ),
            ("candidate AS (", "rate_limit_debit AS"),
        ] {
            let from = sql.find(start).expect("scan start");
            let to = sql.find(end).expect("scan end");
            let scan = &sql[from..to];
            assert!(scan.contains(guard), "{start} has no guard");
            assert!(scan.contains(id), "{start} has no {id}");
        }
    }
}

/// The window claim reads its partial indexes, so it keeps the plain
/// state test. Only a one-row claim names its row.
#[test]
fn the_window_claim_keeps_the_plain_state_test() {
    for sql in [
        claim_task_query(),
        claim_task_query_fenced(),
        claim_query_for(Some(TaskType::Workflow), false, ClaimFairness::Keys),
        owned_claim_query_for(None, false, ClaimFairness::Off),
    ] {
        assert!(sql.contains(BY_ID_STATE_ANCHOR), "{sql}");
        assert!(!sql.contains("CASE WHEN state = 'PENDING'"), "{sql}");
    }
}

#[test]
fn by_id_claim_binds_the_task_id_after_the_base_binds() {
    // The unfenced form binds `$1..$6` exactly as the base query does, so
    // the task id takes the next free position. The fenced form adds the
    // shard and generation binds first, so the task id takes `$9`.
    for bind in ["$1", "$2", "$3", "$4", "$5", "$6"] {
        assert!(claim_task_by_id_query().contains(bind));
        assert!(claim_task_by_id_query_fenced().contains(bind));
    }
    assert!(!claim_task_by_id_query().contains("$8"));
    assert!(!claim_task_by_id_query().contains("$9"));
    assert!(claim_task_by_id_query_fenced().contains("$7"));
    assert!(claim_task_by_id_query_fenced().contains("$8"));
}

#[test]
fn the_by_id_predicate_lands_inside_the_candidate_cte() {
    let by_id = claim_task_by_id_query();
    let predicate = by_id
        .find("AND harvest_task_queue.id = $7")
        .expect("predicate");
    let candidate = by_id.find("candidate AS (").expect("candidate CTE");
    let claimed = by_id.find("claimed AS (").expect("claimed CTE");
    assert!(
        candidate < predicate && predicate < claimed,
        "the by-id predicate must sit inside the candidate CTE"
    );
}

#[test]
fn the_by_id_key_predicate_lands_inside_the_pending_keys_cte() {
    let by_id = claim_task_by_id_query();
    let predicate = by_id.find("AND id = $7").expect("predicate");
    let keys = by_id
        .find("concurrency_pending_keys AS MATERIALIZED (")
        .expect("pending keys CTE");
    let counts = by_id
        .find("concurrency_running_counts AS MATERIALIZED (")
        .expect("running counts CTE");
    assert!(
        keys < predicate && predicate < counts,
        "the by-id key predicate must sit inside concurrency_pending_keys"
    );
}

/// The kind form differs from its base by one literal predicate, spliced
/// into each scan (issues #1787, #1971). Every gate the base query proves
/// therefore holds for it too.
#[test]
fn kind_claim_query_is_the_base_query_plus_one_predicate() {
    for (kind, literal) in [
        (TaskType::Workflow, "'workflow'"),
        (TaskType::Activity, "'activity'"),
    ] {
        let predicate = format!("AND harvest_task_queue.task_type = {literal} ");
        let head_filter = format!("AND k.head_kind = {literal} ");
        for (fenced, base) in [
            (false, claim_task_query()),
            (true, claim_task_query_fenced()),
        ] {
            let query = claim_task_query_for_kind(kind, fenced);
            assert_eq!(
                query.matches(&predicate).count(),
                5,
                "four gated scans and the pin head; {kind} {fenced}"
            );
            assert_eq!(query.matches(&head_filter).count(), 1, "{kind} {fenced}");
            assert_eq!(
                query.replace(&predicate, "").replace(&head_filter, ""),
                base,
                "{kind} {fenced}"
            );
        }
    }
}

/// The kind form adds no bind. The fence keeps `$7` and `$8`.
#[test]
fn kind_claim_query_adds_no_bind() {
    for kind in [TaskType::Workflow, TaskType::Activity] {
        assert!(!claim_task_query_for_kind(kind, false).contains("$7"));
        assert!(claim_task_query_for_kind(kind, true).contains("$8"));
        assert!(!claim_task_query_for_kind(kind, true).contains("$9"));
    }
}

#[test]
fn the_kind_predicate_lands_inside_every_scan() {
    let query = claim_task_query_for_kind(TaskType::Activity, false);
    let predicate = "AND harvest_task_queue.task_type = 'activity'";
    assert_eq!(
        cte(query, "seek_heads", "seek_bounds")
            .matches("AND k.head_kind = 'activity'")
            .count(),
        1,
        "the queue heads of the other kind must not run"
    );
    for (name, next, count) in [
        ("seek_heads", "seek_bounds", 1),
        ("seek_candidate", "seek_held", 1),
        ("seek_held", "seek_contended", 1),
        ("seek_deep_candidate", "legacy_candidate", 1),
        ("legacy_candidate", "candidate", 1),
    ] {
        assert_eq!(
            cte(query, name, next).matches(predicate).count(),
            count,
            "the kind predicate must sit inside {name}"
        );
    }
    assert!(
        cte(query, "seek_deep_rows", "seek_deep_window").contains("FROM seek_contended c")
            && cte(query, "seek_contended", "seek_deep_rows").contains("FROM seek_heads w"),
        "the deep heads take their kind from the kind-filtered window"
    );
    let claimed = query.find("claimed AS (").expect("claimed CTE");
    assert!(
        !query[claimed..].contains(predicate),
        "the claim itself never filters on kind"
    );
}

#[test]
fn due_dispatch_hints_query_orders_for_the_poll_index() {
    let sql = due_dispatch_hints_query();
    assert!(sql.contains("WHERE queue_name = $1"));
    assert!(sql.contains("AND state = 'PENDING'"));
    assert!(sql.contains("AND scheduled_at <= NOW()"));
    assert!(sql.contains("ORDER BY priority DESC, scheduled_at ASC, id ASC"));
    assert!(sql.contains("LIMIT $2"));
    assert!(sql.contains("priority"));
}

/// The keyset predicate is the whole of the sweep pagination (issue #1312).
/// A page of gated rows must not hide every row below it.
#[test]
fn due_dispatch_hints_after_query_pins_the_keyset_predicate() {
    let sql = due_dispatch_hints_after_query();
    assert!(
        sql.contains(
            "AND (priority < $3 \
             OR (priority = $3 AND scheduled_at > $4) \
             OR (priority = $3 AND scheduled_at = $4 AND id > $5))"
        ),
        "the keyset predicate must match the sweep order exactly: {sql}"
    );
}

/// The order is total. Two rows that share a priority and a due time are
/// separated by `id`, so a page boundary is never ambiguous.
#[test]
fn due_dispatch_hints_after_query_walks_the_poll_index_order() {
    let sql = due_dispatch_hints_after_query();
    assert!(sql.contains("WHERE queue_name = $1"));
    assert!(sql.contains("AND state = 'PENDING'"));
    assert!(sql.contains("AND scheduled_at <= NOW()"));
    assert!(sql.contains("ORDER BY priority DESC, scheduled_at ASC, id ASC"));
    assert!(sql.contains("LIMIT $2"));
}

/// The paginated read keeps every gate the unpaginated read has.
#[test]
fn due_dispatch_hints_after_query_skips_a_paused_queue() {
    let sql = due_dispatch_hints_after_query();
    assert!(
        sql.contains(
            "AND NOT EXISTS (SELECT 1 FROM harvest_queue_pauses qp WHERE qp.queue_name = $1)"
        ),
        "the paginated sweep must not republish rows of a paused queue"
    );
}

#[test]
fn due_dispatch_hints_query_skips_a_paused_queue() {
    let sql = due_dispatch_hints_query();
    assert!(
        sql.contains(
            "AND NOT EXISTS (SELECT 1 FROM harvest_queue_pauses qp WHERE qp.queue_name = $1)"
        ),
        "the reconcile sweep must not republish rows of a paused queue"
    );
}

#[test]
fn dispatch_probe_query_reads_state_due_time_and_ownership() {
    let sql = dispatch_probe_query();
    assert!(sql.contains("SELECT state, scheduled_at, worker_id IS NOT NULL AS has_worker"));
    assert!(sql.contains("session_id IS NULL"));
    assert!(sql.contains("sticky_worker_id <> $2"));
    assert!(sql.contains("sticky_until > NOW()"));
    assert!(sql.contains("AS pinned_elsewhere"));
    assert!(sql.contains("WHERE id = $1"));
}

#[test]
fn dispatch_probe_reports_pending_only_for_pending_rows() {
    let probe = |state: &str| DispatchProbe {
        state: state.to_string(),
        scheduled_at: Timestamp::now(),
        has_worker: false,
        pinned_elsewhere: false,
        activity_name: None,
    };
    assert!(probe("PENDING").is_pending());
    assert!(!probe("RUNNING").is_pending());
    assert!(!probe("COMPLETED").is_pending());
}

#[test]
fn primary_repend_returns_every_hint_column() {
    let sql = primary_repend_workflow_task_query();
    assert!(sql.contains("RETURNING id, queue_name, scheduled_at, priority, task_type"));
}

// -------------------------------------------------------------------
// Fair claim splice (issue #1976).
// -------------------------------------------------------------------

/// Every fair claim variant, with the unfair variant it derives from.
fn fair_pairs() -> Vec<(&'static str, &'static str)> {
    let mut pairs = Vec::new();
    for kind in [None, Some(TaskType::Workflow), Some(TaskType::Activity)] {
        for fenced in [false, true] {
            pairs.push((
                claim_query_for(kind, fenced, ClaimFairness::Off),
                claim_query_for(kind, fenced, ClaimFairness::Keys),
            ));
        }
    }
    pairs
}

/// A by-id claim names one row, so a fair by-id claim skips the lag
/// sort. It still charges the key.
/// A repeated queue name gets one place in the fair poll order.
#[test]
fn a_fair_claim_polls_each_queue_once() {
    let queues = ["a", "a", "b", "a"].map(String::from);
    let order: Vec<&str> = distinct_queues(&queues)
        .into_iter()
        .map(String::as_str)
        .collect();
    assert_eq!(order, ["a", "b"]);
}

#[test]
fn a_fair_by_id_claim_uses_the_plain_statement() {
    for fenced in [false, true] {
        assert_eq!(
            claim_by_id_query_for(fenced, ClaimFairness::Keys),
            claim_by_id_query_for(fenced, ClaimFairness::Off)
        );
    }
}

/// The `$n` binds of a statement, sorted and deduplicated.
fn binds(sql: &str) -> Vec<u32> {
    let mut out: Vec<u32> = sql
        .match_indices('$')
        .filter_map(|(i, _)| {
            let digits: String = sql[i + 1..]
                .chars()
                .take_while(char::is_ascii_digit)
                .collect();
            digits.parse().ok()
        })
        .collect();
    out.sort_unstable();
    out.dedup();
    out
}

#[test]
fn fairness_off_claim_is_byte_identical() {
    assert_eq!(
        claim_query_for(None, false, ClaimFairness::Off),
        claim_task_query()
    );
    assert_eq!(
        claim_query_for(None, true, ClaimFairness::Off),
        claim_task_query_fenced()
    );
    for kind in [TaskType::Workflow, TaskType::Activity] {
        for fenced in [false, true] {
            assert_eq!(
                claim_query_for(Some(kind), fenced, ClaimFairness::Off),
                claim_task_query_for_kind(kind, fenced)
            );
        }
    }
    assert_eq!(
        claim_by_id_query_for(false, ClaimFairness::Off),
        claim_task_by_id_query()
    );
    assert_eq!(
        claim_by_id_query_for(true, ClaimFairness::Off),
        claim_task_by_id_query_fenced()
    );
}

#[test]
fn fair_claim_query_preserves_every_gate_and_bind() {
    for (base, fair) in fair_pairs() {
        for gate in CLAIM_GATES {
            assert_eq!(
                base.matches(gate).count(),
                fair.matches(gate).count(),
                "the fair splice changed gate {gate:?}"
            );
        }
        assert_eq!(
            binds(base),
            binds(fair),
            "the fair splice changed the binds"
        );
        assert_eq!(
            base.matches("FOR UPDATE").count(),
            fair.matches("FOR UPDATE").count(),
            "the fair splice changed the row locks"
        );
        assert_eq!(
            base.matches("advisory_xact_lock").count(),
            fair.matches("advisory_xact_lock").count()
        );
    }
}

#[test]
fn fair_claim_sorts_on_the_lag_before_the_due_time() {
    let order = format!("END DESC, {FAIR_LAG_SQL} ASC, {CLAIM_ORDER_DUE_SQL} ASC");
    for (base, fair) in fair_pairs() {
        // One lag term per candidate scan.
        assert_eq!(
            fair.matches(order.as_str()).count(),
            base.matches(FAIR_ORDER_ANCHOR).count(),
            "{fair}"
        );
        // The seek window is off and the full scan always runs.
        assert!(fair.contains("WHERE FALSE "));
        assert!(fair.contains("OR TRUE) "));
        assert!(!fair.contains("fair_lag"), "the lag is not a join");
    }
}

/// A post-claim recheck can give the row back. The claim statement must
/// therefore never charge; the separate charge runs after the rechecks.
#[test]
fn the_fair_claim_statement_never_charges() {
    for (_, fair) in fair_pairs() {
        assert!(
            !fair.contains("INSERT INTO harvest_fairness_state"),
            "{fair}"
        );
        assert!(fair.ends_with("FROM claimed"));
    }
    let src = production_source();
    let body = &src[src
        .find("async fn recheck_and_charge(")
        .expect("helper exists")..];
    let body = &body[..body.find("\n}\n").expect("helper ends")];
    let recheck = body
        .find("apply_post_claim_rechecks")
        .expect("rechecks run");
    let charge = body.find("charge_fairness_key(conn").expect("charge runs");
    assert!(recheck < charge, "the charge must follow the rechecks");
    assert!(
        body.contains("ClaimOutcome::Claimed(task)"),
        "only a kept claim charges"
    );
}

#[test]
fn fair_sql_mirrors_the_model_rules() {
    // lag = max(pass - V, 0): only keys with pass > V are in the map, and
    // a missing key has lag 0.
    assert!(FAIR_LAG_SQL.contains("(s.pass - c.v)::text"));
    assert!(FAIR_LAG_SQL.contains("WHERE s.pass > c.v"));
    assert!(FAIR_LAG_SQL.contains("MAX(last_start) AS v"));
    assert!(FAIR_LAG_SQL.starts_with("COALESCE((("));
    assert!(FAIR_LAG_SQL.ends_with("::float8, 0)"));
    // The map is keyed by queue, then by key, so a lag never crosses
    // queues.
    assert!(FAIR_LAG_SQL.contains("-> harvest_task_queue.queue_name"));
    // A new key starts at V. An existing key starts at max(pass, V).
    assert!(FAIR_CHARGE_SQL.contains("SELECT COALESCE(MAX(last_start), 0) AS v"));
    assert!(FAIR_CHARGE_SQL.contains("SET last_start = GREATEST(fs.pass, EXCLUDED.last_start)"));
    // A key with no override has weight 1.
    assert!(FAIR_CHARGE_SQL.contains("), 1.0)"));
}

#[test]
#[should_panic(expected = "fair claim anchor")]
fn fair_splice_panics_when_an_anchor_is_missing() {
    let _ = splice_fairness("WITH candidate AS ( SELECT 1 ) SELECT * FROM claimed");
}
