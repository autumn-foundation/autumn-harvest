//! Unit tests of the timeout module.

use super::checker::checker_interval;
use super::checker::skip_tick;
use super::classify::TimeoutKind;
use super::classify::TimeoutReason;
use super::classify::classify_workflow_timeout;
use super::classify::effective_chain_timeout;
use super::delivery::ByIdVerdict;
use super::delivery::classify_by_id_outcome;
use super::delivery::should_record_other_live_observed;
use super::force_fail::ForceFailClassification;
use super::force_fail::classify_force_fail_target;
use super::locks::TaskTimeoutDisposition;
use super::locks::expected_task_states_for_timeout;
use super::locks::external_task_timeout_still_due;
use super::locks::named_activity_has_terminal_event;
use super::locks::pause_suppresses_timeout_enforcement;
use super::locks::schedule_to_start_still_expired_query;
use super::locks::schedule_to_start_still_expired_unlocked_query;
use super::locks::task_timeout_disposition;
use super::queries::external_await_outbox_claim_query;
use super::queries::external_cancel_outbox_claim_query;
use super::queries::external_signal_outbox_claim_query;
use super::queries::heartbeat_timeout_query;
use super::queries::schedule_to_close_timeout_query;
use super::queries::schedule_to_start_timeout_query;
use super::queries::start_to_close_timeout_query;
use super::queries::workflow_execution_timeout_query;
use super::queries::workflow_history_ceiling_query;
use super::scan::LIVE_ROW_KEY;
use super::scan::MAX_PAGE_ROWS;
use super::scan::Move;
use super::scan::REFILL_BATCHES;
use super::scan::TIMEOUT_PAGE_COLUMNS;
use super::scan::TIMEOUT_SWEEP_START_SQL;
use super::scan::TimeoutScanCursor;
use super::scan::TimeoutScanLane;
use super::scan::admit_moves;
use super::scan::lapsed_ids;
use super::scan::on_batch;
use super::scan::on_refill_page;
use super::scan::refill_groups;
use super::scan::task_timeout_scans;
use super::scan::timeout_batch_query;
use super::scan::timeout_lane;
use super::scan::timeout_probe_query;
use super::scan::timeout_refill_query;
use super::scan::timeout_scan_bounds;
use crate::error::TimeoutType;
use crate::event::WorkflowEvent;
use crate::telemetry::MetricsRecorder;
use jiff::Timestamp;
use std::collections::HashSet;
use std::time::Duration;

/// Issue #1815: a single-pool checker labels its pool waits and scans
/// with each assigned shard, as the claim path and the pool gauges do. It
/// never reports under a shard the worker does not serve.
#[test]
fn a_single_pool_checker_labels_its_assigned_shards() {
    use super::pass::scan_metric_shards;
    use crate::types::ShardId;
    let shard = ShardId::new;
    assert_eq!(scan_metric_shards(None, None, &[shard(7)]), vec![7]);
    assert_eq!(
        scan_metric_shards(None, None, &[shard(7), shard(3)]),
        vec![3, 7]
    );
    assert_eq!(scan_metric_shards(None, None, &[]), vec![0]);
    assert_eq!(
        scan_metric_shards(Some(shard(5)), Some(shard(5)), &[shard(5)]),
        vec![5]
    );
}
// ── Timeout retry rule (issue #1809, ADR 0005) ───────────────────────

/// A confirmed timeout releases a probe slot either way. Only a probe whose
/// handler started records the trip (issue #1809). An unstarted probe
/// made no downstream call.
#[test]
fn only_a_started_probe_timeout_records_a_trip() {
    use crate::circuit_breaker::{
        AttemptOutcome, CircuitBreakerRegistry, ClaimKey, DispatchDecision,
    };
    use crate::policy::CircuitBreakerPolicy;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::{Duration, Instant};

    #[derive(Default)]
    struct Trips(AtomicUsize);
    impl crate::telemetry::MetricsRecorder for Trips {
        fn record_circuit_tripped(&self, _activity_name: &str) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    for handler_started in [false, true] {
        let mut policies = std::collections::HashMap::new();
        policies.insert(
            "send".to_string(),
            CircuitBreakerPolicy::new(1, Duration::from_secs(30), Duration::from_secs(60)),
        );
        let reg = CircuitBreakerRegistry::new(policies);
        let t0 = Instant::now();
        let DispatchDecision::Allow { token } = reg.on_dispatch("send", t0) else {
            panic!("a closed breaker admits");
        };
        let _ = reg.on_result("send", AttemptOutcome::RetryableFailure, token, t0);
        let t1 = t0 + Duration::from_secs(61);
        let DispatchDecision::Allow { token: probe } = reg.on_dispatch("send", t1) else {
            panic!("the cooldown admits a probe");
        };
        let claim = ClaimKey {
            task_id: uuid::Uuid::from_u128(1809),
            attempt: 1,
            started_at: None,
        };
        reg.begin_claim("send", claim, probe);
        let trips = Trips::default();
        let mut mark =
            super::activity_timeout::ProvisionalTimeoutMark::new(Some(&reg), "send", claim, &trips);
        mark.confirm(handler_started);
        let state = reg.snapshot("send", t1).expect("tracked").state;
        assert_eq!(state, "open", "the probe slot is released");
        assert_eq!(
            AtomicUsize::load(&trips.0, Ordering::SeqCst),
            usize::from(handler_started),
            "handler started: {handler_started}"
        );
    }
}

/// A dropped enforcement rolls its provisional mark back (issue #1809). A
/// result held meanwhile then counts, so a successful probe closes the
/// breaker instead of holding its slot for good.
#[test]
fn a_dropped_enforcement_rolls_its_mark_back() {
    use crate::circuit_breaker::{
        AttemptOutcome, CircuitBreakerRegistry, ClaimKey, DispatchDecision,
    };
    use crate::policy::CircuitBreakerPolicy;
    use std::time::{Duration, Instant};

    let mut policies = std::collections::HashMap::new();
    policies.insert(
        "send".to_string(),
        CircuitBreakerPolicy::new(1, Duration::from_secs(30), Duration::from_secs(60)),
    );
    let reg = CircuitBreakerRegistry::new(policies);
    let t0 = Instant::now();
    let DispatchDecision::Allow { token } = reg.on_dispatch("send", t0) else {
        panic!("a closed breaker admits");
    };
    let _ = reg.on_result("send", AttemptOutcome::RetryableFailure, token, t0);
    let t1 = t0 + Duration::from_secs(61);
    let DispatchDecision::Allow { token: probe } = reg.on_dispatch("send", t1) else {
        panic!("the cooldown admits a probe");
    };
    let claim = ClaimKey {
        task_id: uuid::Uuid::from_u128(1809),
        attempt: 1,
        started_at: None,
    };
    reg.begin_claim("send", claim, probe);
    let metrics = crate::telemetry::NoOpMetrics;
    let mark =
        super::activity_timeout::ProvisionalTimeoutMark::new(Some(&reg), "send", claim, &metrics);
    let held = reg.on_claim_result("send", AttemptOutcome::Success, probe, claim, t1);
    assert_eq!(held, None, "the result waits for the enforcer");
    drop(mark);
    assert_eq!(
        reg.snapshot("send", t1).expect("tracked").state,
        "closed",
        "the rollback applies the held probe success"
    );
}

#[test]
fn only_start_to_close_and_heartbeat_timeouts_retry() {
    use super::TimeoutReason;
    assert!(TimeoutReason::StartToClose.retries_per_policy());
    assert!(TimeoutReason::Heartbeat.retries_per_policy());
    assert!(!TimeoutReason::ScheduleToStart.retries_per_policy());
    assert!(!TimeoutReason::ScheduleToClose.retries_per_policy());
}

// ── task timeout against the locked execution state ─────────────────

#[test]
fn a_task_timeout_is_enforced_only_in_an_open_run() {
    for state in ["RUNNING", "PAUSED"] {
        assert_eq!(
            task_timeout_disposition(state),
            TaskTimeoutDisposition::Enforce,
            "{state}"
        );
    }
}

#[test]
fn a_task_timeout_never_rewrites_a_sealed_run() {
    for state in crate::erase::TERMINAL_STATES {
        assert_eq!(
            task_timeout_disposition(state),
            TaskTimeoutDisposition::FailTaskOnly,
            "{state}"
        );
    }
}

#[test]
fn a_task_timeout_leaves_a_staged_copy_alone() {
    assert_eq!(
        task_timeout_disposition("MIGRATING"),
        TaskTimeoutDisposition::Skip
    );
}

// ── by-id shard-local vs. cross-shard disagreement (issue #1146) ──────

#[test]
fn an_agreeing_shard_local_read_is_recorded() {
    // Resolution saw a terminal winner; the shard-local read agrees. This
    // is issue #751's ordinary `not_running` / no-op-success case and must
    // stay exactly as it was.
    assert_eq!(
        classify_by_id_outcome(false, true, false),
        ByIdVerdict::Record
    );
}

#[test]
fn an_absent_key_with_no_live_expectation_follows_the_grace_window() {
    assert_eq!(
        classify_by_id_outcome(false, false, true),
        ByIdVerdict::NotFoundPolicy
    );
}

#[test]
fn a_terminal_read_against_a_live_expectation_is_left_pending() {
    // THE regression. The cross-shard resolution saw a live run on this
    // shard; the shard-local re-read says terminal. Only the resolution can
    // see across shards, so this is evidence the key MOVED, not that it
    // died. Recording it would durably fail a signal `not_running` — or
    // report a cancel as a no-op success — against a run alive elsewhere.
    assert_eq!(
        classify_by_id_outcome(true, true, false),
        ByIdVerdict::LeavePending
    );
}

#[test]
fn an_absent_read_against_a_live_expectation_is_left_pending() {
    // Same disagreement, and in particular NOT the grace-window path. A
    // shard that just held a live run can report the key absent. That must
    // never start the clock toward a permanent `target_unknown`.
    assert_eq!(
        classify_by_id_outcome(true, false, true),
        ByIdVerdict::LeavePending
    );
}

#[test]
fn a_live_expectation_met_by_a_live_read_is_recorded() {
    assert_eq!(
        classify_by_id_outcome(true, false, false),
        ByIdVerdict::Record
    );
}

#[test]
fn a_terminal_expectation_met_by_a_live_read_is_recorded() {
    // The last reachable row of the matrix. The disagreement runs in the
    // OPPOSITE direction to the one the `expected_live` rule exists for.
    // The global resolution ranked a terminal run as the current one. The
    // shard-local read then found a live run: a new run of the key started
    // in the window between the two reads.
    //
    // Recorded, not left pending. The shard-local read is the more recent
    // view. It is also the one the delivery actually ran against. So its
    // outcome describes what really happened to a real run. The
    // `LeavePending` rule is asymmetric on purpose. It only stops a
    // *terminal-or-absent* shard-local read from durably failing a request.
    // That applies when the global view had just seen the target alive
    // elsewhere. No equivalent hazard exists here: nothing is wrongly failed.
    assert_eq!(
        classify_by_id_outcome(false, false, false),
        ByIdVerdict::Record
    );
}

#[test]
fn the_disagreement_rule_terminates() {
    // `LeavePending` retries, so the rule must not be able to retry
    // forever. It cannot. A retry re-resolves globally. Once the key is
    // terminal everywhere, the global winner is terminal too. That is
    // `expected_live == false`, the recorded row above.
    assert_eq!(
        classify_by_id_outcome(true, true, false),
        ByIdVerdict::LeavePending
    );
    assert_eq!(
        classify_by_id_outcome(false, true, false),
        ByIdVerdict::Record,
        "the very next sweep's classification, once the global view agrees"
    );
}

// ── by-id other-live-observed metric gate (issue #1313) ────────────────

#[test]
fn a_complete_fanout_with_other_live_is_counted() {
    assert!(should_record_other_live_observed(false, true));
}

#[test]
fn a_complete_fanout_with_no_other_live_is_not_counted() {
    assert!(!should_record_other_live_observed(true, true));
}

#[test]
fn a_partial_fanout_with_other_live_is_not_counted() {
    // Review finding (PR #1645). A fan-out that missed a shard AND saw
    // `other_live` is not topology-drift evidence -- it is the
    // ordinary partial-view case `by_id_found_over_incomplete_fanout`
    // already counts. Counting it here too would blur the two.
    assert!(!should_record_other_live_observed(false, false));
}

#[test]
fn a_partial_fanout_with_no_other_live_is_not_counted() {
    assert!(!should_record_other_live_observed(true, false));
}

// ── force_fail_activity classification truth table (issue #765) ────────

fn forced_envelope() -> String {
    use crate::failure::IntoActivityErrorString;
    crate::failure::ActivityFailure::operator_force_failed(Some("ops")).into_error_payload()
}

#[test]
fn classify_force_fail_workflow_task_is_never_forceable() {
    // task_type wins over every state, including RUNNING and an
    // envelope-shaped stored error.
    for state in ["RUNNING", "PENDING", "COMPLETED", "FAILED", "CANCELLED"] {
        assert!(
            matches!(
                classify_force_fail_target("workflow", state, None),
                ForceFailClassification::NotAnActivityTask
            ),
            "workflow task in state {state} must classify NotAnActivityTask"
        );
    }
    assert!(matches!(
        classify_force_fail_target("workflow", "FAILED", Some(&forced_envelope())),
        ForceFailClassification::NotAnActivityTask
    ));
}

#[test]
fn classify_force_fail_running_activity_is_forceable() {
    assert!(matches!(
        classify_force_fail_target("activity", "RUNNING", None),
        ForceFailClassification::Forceable
    ));
    // A stale stored error from an earlier retry attempt does not change
    // the verdict for a currently-RUNNING row.
    assert!(matches!(
        classify_force_fail_target("activity", "RUNNING", Some("earlier transient error")),
        ForceFailClassification::Forceable
    ));
}

#[test]
fn classify_force_fail_failed_with_forced_envelope_is_already_forced() {
    assert!(matches!(
        classify_force_fail_target("activity", "FAILED", Some(&forced_envelope())),
        ForceFailClassification::AlreadyForced
    ));
}

#[test]
fn classify_force_fail_failed_with_genuine_error_is_not_running() {
    use crate::failure::IntoActivityErrorString;

    // A genuinely failed task (plain string error) is NOT the idempotent
    // no-op case — re-forcing it must conflict.
    assert!(matches!(
        classify_force_fail_target("activity", "FAILED", Some("connection refused")),
        ForceFailClassification::NotRunning
    ));
    // A typed-but-differently-caused failure is also a conflict.
    let other_typed =
        crate::failure::ActivityFailure::non_retryable("InvalidInput", "bad").into_error_payload();
    assert!(matches!(
        classify_force_fail_target("activity", "FAILED", Some(&other_typed)),
        ForceFailClassification::NotRunning
    ));
    // FAILED with no stored error at all is a conflict, not idempotent.
    assert!(matches!(
        classify_force_fail_target("activity", "FAILED", None),
        ForceFailClassification::NotRunning
    ));
}

#[test]
fn classify_force_fail_other_states_are_not_running() {
    for state in ["PENDING", "COMPLETED", "CANCELLED", "TIMED_OUT"] {
        assert!(
            matches!(
                classify_force_fail_target("activity", state, None),
                ForceFailClassification::NotRunning
            ),
            "activity task in state {state} must classify NotRunning"
        );
    }
}

// ── named_activity_has_terminal_event (issue #765, legacy-row 409) ─────

fn scheduled(name: &str, activity_id: crate::types::ActivityExecId) -> WorkflowEvent {
    WorkflowEvent::ActivityScheduled {
        activity_id,
        name: name.to_string(),
        input: serde_json::Value::Null,
        queue: "default".to_string(),
    }
}

#[test]
fn named_terminal_true_when_scheduled_activity_completed() {
    let id = crate::types::ActivityExecId::new();
    let history = vec![
        scheduled("hung_activity", id),
        WorkflowEvent::ActivityCompleted {
            activity_id: id,
            output: serde_json::Value::Null,
        },
    ];
    assert!(named_activity_has_terminal_event(&history, "hung_activity"));
}

#[test]
fn named_terminal_false_when_activity_still_pending() {
    let id = crate::types::ActivityExecId::new();
    let history = vec![scheduled("hung_activity", id)];
    assert!(!named_activity_has_terminal_event(
        &history,
        "hung_activity"
    ));
}

#[test]
fn named_terminal_false_when_never_scheduled() {
    let other = crate::types::ActivityExecId::new();
    let history = vec![
        scheduled("other_activity", other),
        WorkflowEvent::ActivityFailed {
            activity_id: other,
            error: "boom".to_string(),
            attempt: 1,
            error_type: "Error".to_string(),
            non_retryable: false,
            details: None,
        },
    ];
    assert!(!named_activity_has_terminal_event(
        &history,
        "hung_activity"
    ));
}

#[test]
fn named_terminal_true_when_any_same_named_schedule_is_terminal() {
    // Two scheduled activities share a name, and one terminal is enough.
    // The name-based fallback cannot tell which one a legacy
    // (activity_id = NULL) task row corresponds to.
    let a = crate::types::ActivityExecId::new();
    let b = crate::types::ActivityExecId::new();
    let history = vec![
        scheduled("hung_activity", a),
        scheduled("hung_activity", b),
        WorkflowEvent::ActivityTimedOut {
            activity_id: a,
            timeout_type: crate::error::TimeoutType::StartToClose,
        },
    ];
    assert!(named_activity_has_terminal_event(&history, "hung_activity"));
}

#[test]
fn refill_query_reads_one_bounded_page_of_live_rows() {
    let predicate = heartbeat_timeout_query();
    // The first page of a sweep is bounded only by the clock.
    let first = timeout_refill_query(&[0], false);
    assert!(first.starts_with(&format!(
        "WITH page AS MATERIALIZED (SELECT {TIMEOUT_PAGE_COLUMNS}, {LIVE_ROW_KEY} AS row_key \
         FROM harvest_task_queue WHERE state IN ('PENDING', 'RUNNING') \
         AND {LIVE_ROW_KEY} <= $2 ORDER BY {LIVE_ROW_KEY}, id LIMIT $1)"
    )));
    assert!(!first.contains("$3"));
    // A later page starts after the last row of the previous one. Both
    // bounds are on the index key, so the index scan applies them.
    let next = timeout_refill_query(&[0], true);
    assert!(next.contains(&format!(
        "AND {LIVE_ROW_KEY} <= $4 AND {LIVE_ROW_KEY} >= $1 \
         AND ({LIVE_ROW_KEY}, id) > ($1, $2) ORDER BY {LIVE_ROW_KEY}, id LIMIT $3)"
    )));
    // The predicate reads the page, not the table.
    let on_page = on_refill_page(predicate).replace("NOW()", "$4");
    assert!(next.contains(&format!(
        "m0 AS (SELECT q.id, q.row_key FROM ({on_page}) q)"
    )));
    assert!(next.contains("SELECT 0 AS lane, e.id, e.row_key FROM (SELECT id, row_key FROM m0) e"));
    // Each lane's queue keeps the page's order, oldest first.
    assert!(next.contains("ORDER BY d.lane, d.row_key, d.id) AS lanes"));
    assert!(next.contains("ORDER BY d.lane, d.row_key, d.id) AS expired"));
    assert!(next.contains("AS last_key"));
    assert!(next.contains("AS last_id"));
    assert!(next.contains("(SELECT COUNT(*) FROM page) AS rows_read"));
}

/// The column names of `harvest_task_queue`, read from the schema.
///
/// The table splits over a core and an extension declaration (issue
/// #2492). This reads both, so a moved column stays in the check.
fn task_queue_columns() -> Vec<String> {
    let schema = std::fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/src/schema.rs"))
        .expect("read the schema");
    let mut columns = Vec::new();
    for declaration in ["harvest_task_queue (id)", "harvest_task_queue_ext (id)"] {
        let start = schema.find(declaration).expect("the task queue table");
        let body = &schema[start..];
        let body = &body[..body.find("\n    }").expect("the end of the table")];
        columns.extend(
            body.lines()
                .filter_map(|line| line.split_once("->"))
                .map(|(name, _)| name.trim().to_owned())
                .filter(|name| !name.is_empty() && !name.contains(' ')),
        );
    }
    columns.sort();
    columns.dedup();
    columns
}

/// Whether `sql` names `column` as a whole word.
fn names_column(sql: &str, column: &str) -> bool {
    let word = |c: char| c.is_ascii_alphanumeric() || c == '_';
    sql.match_indices(column).any(|(at, _)| {
        let before = sql[..at].chars().next_back();
        let after = sql[at + column.len()..].chars().next();
        !before.is_some_and(word) && !after.is_some_and(word)
    })
}

#[test]
fn the_refill_page_holds_only_the_columns_its_predicates_read() {
    let columns = task_queue_columns();
    assert!(columns.len() > 20, "{columns:?}");
    let sql = timeout_refill_query(&[0, 1, 2, 3], true);
    let page = &sql[..sql.find("), tail AS").expect("the page CTE")];
    // Payload columns such as `input` and `context_headers` stay out of
    // the page. The bounded batch query loads whole rows.
    assert!(!page.contains("harvest_task_queue.*"), "{page}");
    assert!(!names_column(page, "input"), "{page}");
    // Every column that a predicate reads is on the page.
    for (_, predicate) in task_timeout_scans() {
        for column in columns.iter().filter(|c| names_column(predicate, c)) {
            assert!(
                names_column(page, column),
                "the page must hold `{column}`: {page}"
            );
        }
    }
}

#[test]
fn every_predicate_reads_the_task_queue_once_at_its_top_level() {
    for (reason, predicate) in task_timeout_scans() {
        assert_eq!(
            predicate.matches("harvest_task_queue").count(),
            1,
            "{reason:?} must read the task queue once, or the page rewrite misses a read"
        );
        let on_page = on_refill_page(predicate);
        assert!(
            on_page.contains("FROM page") && !on_page.contains("harvest_task_queue"),
            "{reason:?} must read the page after the rewrite: {on_page}"
        );
    }
}

#[test]
fn live_row_key_matches_the_index_expression() {
    // Read at run time: the migration hygiene guard bans `include_str!`
    // of a migration outside the paved-path helper.
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("migrations")
        .join("20261002110913_harvest_task_queue_live_created_index")
        .join("up.sql");
    let migration = std::fs::read_to_string(path).expect("read the index migration");
    assert!(migration.contains(&format!("(({LIVE_ROW_KEY}), id)")));
}

#[test]
fn refill_query_tests_expiry_against_the_sweep_clock() {
    // Every reason alone and all of them together, with all earlier
    // reasons as exclusions.
    for group in [&[0][..], &[1], &[2], &[3], &[0, 1, 2, 3]] {
        for after in [false, true] {
            let sql = timeout_refill_query(group, after);
            assert!(
                !sql.contains("NOW()"),
                "a refill must not use the live clock: {sql}"
            );
        }
    }
}

#[test]
fn sweep_start_takes_the_database_clock() {
    assert_eq!(TIMEOUT_SWEEP_START_SQL, "SELECT NOW() AS as_of");
}

#[test]
fn refill_query_leaves_a_row_to_the_first_reason_it_matches() {
    let higher = heartbeat_timeout_query();
    let sql = timeout_refill_query(&[1], true);
    // The earlier reason is tested at its own lane's clock, and only for
    // rows ahead of that lane's cursor.
    let higher = on_refill_page(higher).replace("NOW()", "($5)[1]");
    assert!(sql.contains(&format!(
        " EXCEPT SELECT h.id, h.row_key FROM ({higher}) h WHERE h.row_key <= ($5)[1] \
         AND (($6)[1] IS NULL OR (h.row_key, h.id) > (($6)[1], ($7)[1]))"
    )));
    // A row that an earlier lane holds is left to it, whatever it
    // matches. A later lane's held rows do not count.
    assert!(sql.contains(
        " EXCEPT SELECT p.id, p.row_key FROM page p \
         WHERE p.id IN (SELECT u.id FROM unnest($8, $9) AS u(id, lane) \
         WHERE u.lane < 1)"
    ));
    // A first lane has no earlier lane, so it binds no lane params.
    let first = timeout_refill_query(&[0], true);
    assert!(!first.contains("$5") && !first.contains("EXCEPT"));
}

#[test]
fn a_shared_refill_reads_the_task_queue_once() {
    let sql = timeout_refill_query(&[0, 1, 2, 3], true);
    assert_eq!(sql.matches("harvest_task_queue").count(), 1, "{sql}");
    // Each lane tests its own reason against the one page, and leaves
    // to an earlier lane the rows that lane holds.
    for lane in 0..4 {
        assert!(
            sql.contains(&format!("SELECT {lane} AS lane, e.id")),
            "{sql}"
        );
    }
    for lane in 1..4 {
        assert!(sql.contains(&format!("WHERE u.lane < {lane})")), "{sql}");
    }
    // An earlier lane of the group is left its match set. Its predicate
    // is not tested again, so the costly schedule-to-start subqueries
    // appear once and the plan stays below the JIT inline threshold.
    assert!(
        sql.contains("FROM m2 EXCEPT SELECT id, row_key FROM m0"),
        "{sql}"
    );
    assert!(
        sql.contains("FROM m3 EXCEPT SELECT id, row_key FROM m0"),
        "{sql}"
    );
    assert!(!sql.contains("($5)[1]"), "{sql}");
    assert_eq!(sql.matches("harvest_queue_pauses").count(), 1, "{sql}");
}

#[test]
fn a_lane_outside_the_group_keeps_its_own_clock_and_cursor() {
    // Lane 1 has a queue. Lanes 2 and 3 test it at its claim's clock and
    // cursor, and test lane 0 through its match set.
    let sql = timeout_refill_query(&[0, 2, 3], true);
    let lane_1 = on_refill_page(start_to_close_timeout_query()).replace("NOW()", "($5)[2]");
    assert_eq!(sql.matches(&lane_1).count(), 2, "{sql}");
    assert!(!sql.contains("m1 AS"), "{sql}");
}

#[test]
fn a_lane_holds_its_moved_and_retried_rows_after_its_sweep() {
    let (moved, retried, queued) = (
        uuid::Uuid::new_v4(),
        uuid::Uuid::new_v4(),
        uuid::Uuid::new_v4(),
    );
    let lane = TimeoutScanLane {
        as_of: Some(jiff::Timestamp::now()),
        queued: [queued].into(),
        retry: vec![(retried, 1)],
        moved: [moved].into(),
        ..TimeoutScanLane::default()
    };
    // A batch of two takes the retry and the queued row. The moved row
    // waits, and the sweep is on its last page.
    let claim = lane.claim(2);
    assert_eq!(claim.clock, None);
    // A later lane must still leave each held row to this lane.
    let held: HashSet<_> = claim.held.into_iter().collect();
    assert_eq!(held, HashSet::from([moved, retried, queued]));
}

#[test]
fn batch_query_loads_by_id_and_checks_the_predicate_again() {
    let predicate = start_to_close_timeout_query();
    let sql = timeout_batch_query(predicate);
    assert_eq!(
        sql,
        format!(
            "WITH batch AS MATERIALIZED (SELECT * FROM harvest_task_queue \
             WHERE id = ANY($1)) SELECT q.* FROM ({}) q ORDER BY q.id",
            on_batch(predicate)
        )
    );
    // The batch keeps the reason of the refill. See the integration test
    // `a_queued_row_keeps_its_reason_when_an_earlier_one_starts_to_match`.
    assert!(!sql.contains("NOT EXISTS"));
    assert!(!sql.contains("LIMIT"));
}

#[test]
fn retries_and_queued_rows_share_one_batch_limit() {
    let reason = TimeoutReason::StartToClose;
    let lane = timeout_lane(&reason);
    let ids = |n| (0..n).map(|_| uuid::Uuid::new_v4()).collect::<Vec<_>>();
    let mut cursor = TimeoutScanCursor::default();
    let queued = ids(5);
    cursor.lanes[lane].queued = queued.clone().into();
    let failed = ids(2);
    for id in &failed {
        cursor.retry(&reason, *id);
    }
    // Retries come first and take slots from the same limit.
    let batch = cursor.lanes[lane].next_batch(3);
    assert_eq!(batch, [failed[0], failed[1], queued[0]]);
    cursor.lanes[lane].commit_batch(3);
    assert_eq!(cursor.lanes[lane].next_batch(3), queued[1..4]);

    // More retries than the limit wait for the next pass.
    let failed = ids(7);
    for id in &failed {
        cursor.retry(&reason, *id);
    }
    assert_eq!(cursor.lanes[lane].next_batch(3), failed[..3]);
    cursor.lanes[lane].commit_batch(3);
    assert_eq!(cursor.lanes[lane].next_batch(3), failed[3..6]);
}

#[test]
fn a_row_is_tried_at_most_three_passes_in_a_row() {
    let reason = TimeoutReason::Heartbeat;
    let lane = timeout_lane(&reason);
    let id = uuid::Uuid::new_v4();
    let mut cursor = TimeoutScanCursor::default();
    // The first try failed. Two more tries follow, then the row waits
    // for the next sweep, so it cannot hold a slot forever.
    cursor.retry(&reason, id);
    for _ in 0..2 {
        assert_eq!(cursor.lanes[lane].next_batch(1), [id]);
        cursor.lanes[lane].commit_batch(1);
        cursor.retry(&reason, id);
    }
    assert_eq!(cursor.lanes[lane].next_batch(1), Vec::<uuid::Uuid>::new());
}

#[test]
fn a_tick_without_a_connection_ends_the_run() {
    use crate::scanner_lease::{LeaderFailures, ScannerRole};
    let mut ran_last_tick = true;
    let mut failures = LeaderFailures::default();
    assert!(!failures.record(ScannerRole::Leader, true));
    assert!(!failures.record(ScannerRole::Leader, true));
    skip_tick(&mut ran_last_tick, &mut failures);
    // The next pass starts a new sweep. The lease may have moved during
    // the gap, so the run of failed passes starts again too.
    assert!(!ran_last_tick);
    assert!(!failures.record(ScannerRole::Leader, true));
    assert!(!failures.record(ScannerRole::Leader, true));
    assert!(failures.record(ScannerRole::Leader, true));
}

#[test]
fn only_a_leased_checker_caps_its_interval() {
    use crate::scanner_lease::{MAX_SCANNER_INTERVAL, MIN_SCANNER_INTERVAL};
    let day = Duration::from_hours(24);
    assert_eq!(checker_interval(day, true), MAX_SCANNER_INTERVAL);
    assert_eq!(checker_interval(day, false), day);
    for leased in [true, false] {
        assert_eq!(
            checker_interval(Duration::ZERO, leased),
            MIN_SCANNER_INTERVAL
        );
    }
}

#[test]
fn an_oversized_batch_cannot_raise_the_page_bound() {
    assert_eq!(timeout_scan_bounds(0), (1, REFILL_BATCHES));
    assert_eq!(timeout_scan_bounds(500), (500, 500 * REFILL_BATCHES));
    let (limit, page_rows) = timeout_scan_bounds(i64::from(u32::MAX));
    assert_eq!((limit, page_rows), (MAX_PAGE_ROWS, MAX_PAGE_ROWS));
}

#[test]
fn a_refill_skips_rows_that_wait_for_a_retry() {
    let (failing, other) = (uuid::Uuid::new_v4(), uuid::Uuid::new_v4());
    let mut lane = TimeoutScanLane {
        retry: vec![(failing, 1)],
        ..TimeoutScanLane::default()
    };
    // A new sweep reads the failing row again. A second, queued copy
    // would count as a first try and reset the cap on tries in a row.
    lane.queue_refill([failing, other]);
    assert_eq!(lane.queued, [other]);
}

#[test]
fn lapsed_ids_stay_linear_at_the_largest_batch() {
    let limit = usize::try_from(MAX_PAGE_ROWS).expect("fits");
    let batch: Vec<uuid::Uuid> = (0..limit).map(|_| uuid::Uuid::new_v4()).collect();
    let started = std::time::Instant::now();
    assert_eq!(lapsed_ids(&batch, batch[1..].iter().copied()), batch[..1]);
    // A scan of the page per id takes minutes here. A set takes far
    // less than a second, even in a debug build.
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "took {:?}",
        started.elapsed()
    );
}

#[test]
fn moved_rows_do_not_hold_back_a_refill() {
    let mut lanes: [TimeoutScanLane; 4] = Default::default();
    admit_moves(&mut lanes, vec![to_lane_3(uuid::Uuid::new_v4())], 1);
    // The lane refills when its queue runs empty. A move must not fill
    // that queue, or steady moves would stop the lane's sweep.
    assert!(lanes[3].queued.is_empty());
    assert_eq!(lanes[3].moved.len(), 1);
}

#[test]
fn moved_and_queued_rows_share_each_batch() {
    let ids = |n| (0..n).map(|_| uuid::Uuid::new_v4()).collect::<Vec<_>>();
    let mut lane = TimeoutScanLane {
        queued: ids(10).into(),
        moved: ids(10).into(),
        ..TimeoutScanLane::default()
    };
    // Two each at a limit of 4.
    assert_eq!(lane.batch_split(4), (0, 2, 2));
    // At a limit of 1, the slot alternates between them.
    let mut picks = Vec::new();
    for _ in 0..4 {
        let (_, moved, queued) = lane.batch_split(1);
        picks.push((moved, queued));
        lane.commit_batch(1);
    }
    assert_eq!(picks, [(0, 1), (1, 0), (0, 1), (1, 0)]);
    // A slot one list leaves unused goes to the other.
    let lane = TimeoutScanLane {
        moved: ids(5).into(),
        ..TimeoutScanLane::default()
    };
    assert_eq!(lane.batch_split(4), (0, 4, 0));
}

/// The probe for lapsed rows needs their ids only. It must not load task
/// payloads, which a batch of 100,000 rows makes large.
fn to_lane_3(id: uuid::Uuid) -> Move {
    Move { from: 0, to: 3, id }
}

/// Three source lanes can each move a full batch into one lane in one
/// pass. The lane takes one batch. Each other move waits at the front
/// of its source lane's queue, so it stays held and is probed again.
/// No move is dropped, and no list grows past its bound.
#[test]
fn a_move_past_the_cap_waits_in_its_source_lane() {
    let mut lanes: [TimeoutScanLane; 4] = Default::default();
    let ids: Vec<uuid::Uuid> = (0..6).map(|_| uuid::Uuid::new_v4()).collect();
    lanes[1].queued.push_back(ids[5]);
    let moves = [
        (0, ids[0]),
        (0, ids[1]),
        (1, ids[2]),
        (2, ids[3]),
        (2, ids[4]),
    ]
    .into_iter()
    .map(|(from, id)| Move { from, to: 3, id })
    .collect();
    admit_moves(&mut lanes, moves, 2);
    assert_eq!(lanes[3].moved, ids[..2].to_vec());
    assert_eq!(lanes[0].queued, [] as [uuid::Uuid; 0]);
    assert_eq!(lanes[1].queued, [ids[2], ids[5]]);
    assert_eq!(lanes[2].queued, ids[3..5].to_vec());
    // A row the lane already holds is not added twice.
    admit_moves(&mut lanes, vec![to_lane_3(ids[0])], 2);
    assert_eq!(lanes[3].moved, ids[..2].to_vec());
    assert!(lanes[0].queued.is_empty());
}

#[test]
fn the_lapsed_row_probe_selects_ids_only() {
    for (_, predicate) in task_timeout_scans() {
        let sql = timeout_probe_query(predicate);
        assert!(
            sql.starts_with("WITH batch AS MATERIALIZED (") && sql.contains(" SELECT q.id FROM ("),
            "{sql}"
        );
    }
}

#[test]
fn moved_rows_wait_behind_the_rows_already_queued() {
    let ids = |n| (0..n).map(|_| uuid::Uuid::new_v4()).collect::<Vec<_>>();
    let waiting = ids(2);
    let moved = ids(2);
    let mut lanes: [TimeoutScanLane; 4] = Default::default();
    lanes[3].moved = waiting.clone().into();
    admit_moves(
        &mut lanes,
        moved.iter().map(|id| to_lane_3(*id)).collect(),
        4,
    );
    // First in, first out among moved rows.
    let order: Vec<_> = lanes[3].moved.iter().copied().collect();
    assert_eq!(order, [waiting, moved].concat());
}

#[test]
fn a_batch_stays_queued_until_it_loads() {
    let lane = TimeoutScanLane {
        queued: std::collections::VecDeque::from([uuid::Uuid::new_v4()]),
        retry: vec![(uuid::Uuid::new_v4(), 1)],
        ..TimeoutScanLane::default()
    };
    let before = lane.clone();
    let _ = lane.next_batch(1);
    assert_eq!(lane, before);
}

#[test]
fn timeout_lanes_follow_the_scan_order() {
    for (index, (reason, _)) in task_timeout_scans().into_iter().enumerate() {
        assert_eq!(timeout_lane(&reason), index, "{reason:?}");
    }
}

#[test]
fn a_cursor_starts_a_new_sweep_after_a_tick_without_a_pass() {
    let mut cursor = TimeoutScanCursor::default();
    cursor.lanes[1] = TimeoutScanLane {
        after: Some((jiff::Timestamp::now(), uuid::Uuid::new_v4())),
        as_of: Some(jiff::Timestamp::now()),
        queued: std::collections::VecDeque::from([uuid::Uuid::new_v4()]),
        retry: vec![(uuid::Uuid::new_v4(), 1)],
        loaded_retries: [(uuid::Uuid::new_v4(), 1)].into(),
        moved: std::collections::VecDeque::from([uuid::Uuid::new_v4()]),
        favor_moved: true,
    };
    let mid_sweep = cursor.clone();
    // A leader that ran the last tick goes on with its sweep.
    cursor.resume(true);
    assert_eq!(cursor, mid_sweep);
    // A replica back from standby starts again with a new clock.
    cursor.resume(false);
    assert_eq!(cursor, TimeoutScanCursor::default());
}

/// Lanes that each need a refill at one sweep clock and one cursor.
fn lanes_in_step() -> [TimeoutScanLane; 4] {
    let lane = TimeoutScanLane {
        as_of: Some(jiff::Timestamp::now()),
        ..TimeoutScanLane::default()
    };
    std::array::from_fn(|_| lane.clone())
}

#[test]
fn lanes_at_one_position_share_a_refill() {
    assert_eq!(refill_groups(&lanes_in_step()), [vec![0, 1, 2, 3]]);
}

#[test]
fn a_lane_with_a_queue_does_not_split_a_refill() {
    // Lane 1 needs no refill. Its claim is known before the refill, so
    // lanes 2 and 3 can still join lane 0.
    let mut lanes = lanes_in_step();
    lanes[1].queued.push_back(uuid::Uuid::new_v4());
    assert_eq!(refill_groups(&lanes), [vec![0, 2, 3]]);
}

#[test]
fn a_lane_at_another_position_ends_a_refill_group() {
    // Lane 2 refills at another cursor. Its claim is known only after
    // its own refill, so lane 3 cannot join lane 0 across it.
    let mut lanes = lanes_in_step();
    lanes[2].after = Some((jiff::Timestamp::now(), uuid::Uuid::new_v4()));
    assert_eq!(refill_groups(&lanes), [vec![0, 1], vec![2], vec![3]]);
    // A lane with another sweep clock is at another position too.
    let mut lanes = lanes_in_step();
    lanes[1].as_of = lanes[0]
        .as_of
        .map(|t| t - jiff::SignedDuration::from_secs(1));
    assert_eq!(refill_groups(&lanes), [vec![0], vec![1], vec![2, 3]]);
}

#[test]
fn a_refill_group_can_start_after_lane_0() {
    let mut lanes = lanes_in_step();
    lanes[0].queued.push_back(uuid::Uuid::new_v4());
    assert_eq!(refill_groups(&lanes), [vec![1, 2, 3]]);
    // Lanes that all have a queue do not refill.
    for lane in &mut lanes {
        lane.queued.push_back(uuid::Uuid::new_v4());
    }
    assert_eq!(refill_groups(&lanes), Vec::<Vec<usize>>::new());
}

#[test]
fn a_failed_row_is_retried_in_its_own_lane() {
    let mut cursor = TimeoutScanCursor::default();
    let id = uuid::Uuid::new_v4();
    cursor.retry(&TimeoutReason::ScheduleToStart, id);
    assert_eq!(cursor.lanes[2].retry, vec![(id, 1)]);
    assert!(
        cursor
            .lanes
            .iter()
            .enumerate()
            .all(|(i, l)| i == 2 || l.retry.is_empty())
    );
}

#[test]
fn task_timeout_scans_keep_their_enforcement_order() {
    let reasons: Vec<_> = task_timeout_scans().into_iter().map(|(r, _)| r).collect();
    assert_eq!(
        reasons,
        [
            TimeoutReason::Heartbeat,
            TimeoutReason::StartToClose,
            TimeoutReason::ScheduleToStart,
            TimeoutReason::ScheduleToClose,
        ]
    );
}

#[test]
fn heartbeat_timeout_query_references_correct_table() {
    let sql = heartbeat_timeout_query();
    assert!(
        sql.contains("harvest_task_queue"),
        "should query harvest_task_queue"
    );
    assert!(sql.contains("RUNNING"), "should filter for RUNNING state");
    assert!(
        sql.contains("heartbeat_timeout"),
        "should reference heartbeat_timeout column"
    );
    assert!(
        sql.contains("last_heartbeat_at"),
        "should reference last_heartbeat_at column"
    );
}

#[test]
fn start_to_close_timeout_query_references_correct_columns() {
    let sql = start_to_close_timeout_query();
    assert!(
        sql.contains("harvest_task_queue"),
        "should query harvest_task_queue"
    );
    assert!(sql.contains("RUNNING"), "should filter for RUNNING state");
    assert!(
        sql.contains("start_to_close"),
        "should reference start_to_close column"
    );
    assert!(
        sql.contains("started_at"),
        "should reference started_at column"
    );
}

/// Issue #619: the stale-scan guard must re-read the row under a lock and
/// judge it against *real* current time.
///
/// `FOR UPDATE` serializes this read against the `scheduled_at` shift of
/// `resume_queue`. `clock_timestamp()`, not `NOW()`, keeps it honest.
/// `NOW()` is frozen at transaction start, before this transaction waited
/// on the queue advisory lock. It would judge the deadline against a stale
/// instant.
#[cfg(feature = "db")]
#[test]
fn stale_scan_guard_relocks_the_row_and_uses_real_time() {
    let sql = schedule_to_start_still_expired_query();
    assert!(
        sql.contains("FOR UPDATE"),
        "the re-read must lock the row so it serializes against the resume \
         shift; got:\n{sql}"
    );
    assert!(
        sql.contains("clock_timestamp()"),
        "must compare against real current time, not the transaction's frozen \
         NOW(); got:\n{sql}"
    );
    assert!(
        !sql.contains("NOW()"),
        "NOW() is frozen at transaction start, i.e. before the advisory-lock \
         wait, so it would judge a credited-forward deadline as still expired; \
         got:\n{sql}"
    );
    assert!(
        sql.contains("scheduled_at + schedule_to_start"),
        "must recompute the deadline from the row's current columns; got:\n{sql}"
    );
    assert!(
        sql.contains("schedule_to_start IS NOT NULL"),
        "a row with no schedule-to-start has no such deadline to enforce; got:\n{sql}"
    );
}

/// Issue #619: the locked deadline re-read must never precede the
/// execution-row lock.
///
/// The documented `harvest_task_queue` order is execution row -> task row,
/// and `resume_workflow_execution` follows it. It takes the execution
/// `FOR UPDATE`, then runs a plain *waiting* `UPDATE` of the task rows of
/// this execution. Unlike its external-task sibling, that shift has no
/// `SKIP LOCKED` escape. An earlier version put the locked re-read before
/// the execution lock and inverted it.
/// A resume racing a `schedule_to_start` sweep could then deadlock, and
/// Postgres would abort one of them.
///
/// Source-level because the hazard is *statement order*, which no SQL-shape
/// assertion can see. Checked per enforcement function so a later edit that
/// reintroduces the locked call early in either one fails here.
#[test]
fn locked_deadline_reread_never_precedes_the_execution_lock() {
    let src = crate::module_source("timeout");
    for func in [
        "pub(super) async fn enforce_activity_timeout(",
        "pub(super) async fn enforce_workflow_timeout(",
    ] {
        // A declaration starts a line. The literals above do not.
        let Some(start) = src.find(&format!("\n{func}")) else {
            continue;
        };
        let body = &src[start + 1..];
        // Bound the search to this function: its closing brace at column 0.
        let end = body.find("\n}\n").map_or(body.len(), |o| o + 1);
        let body = &body[..end];

        let locked = body
            .find("schedule_to_start_still_expired(conn")
            .expect("each schedule_to_start path must keep the authoritative locked re-read");
        let exec_lock = body
            .find("lock_workflow_execution_row_and_load_history(conn")
            .expect("each schedule_to_start path must lock the execution row explicitly");
        assert!(
            exec_lock < locked,
            "{func}: the locked schedule_to_start re-read must come AFTER the \
             execution-row lock, or it takes a task row first and deadlocks \
             against resume_workflow_execution (execution row -> task rows)"
        );

        let unlocked = body
            .find("schedule_to_start_still_expired_unlocked(conn")
            .expect("the pre-execution-lock fast path must stay unlocked");
        assert!(
            unlocked < exec_lock,
            "{func}: the unlocked fast path exists to bail before the \
             execution lock and history load; after it, it is pointless"
        );
    }
}

/// The two deadline queries must differ only by `FOR UPDATE`, so the fast
/// path can never disagree with the authoritative check about expiry.
#[test]
fn the_two_deadline_queries_differ_only_by_for_update() {
    let locked = schedule_to_start_still_expired_query();
    let unlocked = schedule_to_start_still_expired_unlocked_query();
    assert!(
        locked.ends_with(" FOR UPDATE"),
        "the authoritative re-read must lock the row; got:\n{locked}"
    );
    assert!(
        !unlocked.contains("FOR UPDATE"),
        "the fast path must take no lock, or it reintroduces the inverted \
         lock order it exists to avoid; got:\n{unlocked}"
    );
    assert_eq!(
        locked.trim_end_matches(" FOR UPDATE"),
        unlocked,
        "the two deadline queries must be identical apart from FOR UPDATE"
    );
}

/// This query is a `const fn`, so it must hardcode its anti-join and not
/// call the renderer. Pin the two together. Otherwise a fix to
/// [`crate::activity_pause::activity_pause_anti_join`] silently misses
/// this scan. It decides whether a held task is terminally failed (issue
/// #807 AC3), so it is the highest-consequence of the three copies.
#[test]
fn schedule_to_start_scan_matches_the_shared_activity_pause_renderer() {
    let rendered = crate::activity_pause::activity_pause_anti_join("t");
    assert!(
        schedule_to_start_timeout_query().contains(&rendered),
        "the hardcoded activity-pause anti-join has drifted from the shared \
         renderer.\nexpected to find:\n  {rendered}\nin:\n{}",
        schedule_to_start_timeout_query()
    );
}

#[test]
fn schedule_to_start_timeout_query_references_correct_columns() {
    let sql = schedule_to_start_timeout_query();
    assert!(
        sql.contains("harvest_task_queue"),
        "should query harvest_task_queue"
    );
    assert!(sql.contains("PENDING"), "should filter for PENDING state");
    assert!(
        sql.contains("schedule_to_start"),
        "should reference schedule_to_start column"
    );
    assert!(
        sql.contains("scheduled_at"),
        "should reference scheduled_at column"
    );
}

#[test]
fn schedule_to_close_timeout_query_references_correct_columns() {
    let sql = schedule_to_close_timeout_query();
    assert!(
        sql.contains("harvest_task_queue"),
        "should query harvest_task_queue"
    );
    assert!(
        sql.contains("RUNNING") && sql.contains("PENDING"),
        "should filter for both RUNNING and PENDING states"
    );
    assert!(
        sql.contains("schedule_to_close_at"),
        "should reference schedule_to_close_at column"
    );
    assert!(sql.contains("NOW()"), "should compare against NOW()");
}

#[test]
fn schedule_to_close_timeout_query_excludes_paused_executions() {
    // AC5 (issue #609): the cross-retry wall-clock deadline is suspended
    // while the owning execution is PAUSED. The scanner must skip those
    // tasks. Resume shifts `schedule_to_close_at` forward by the pause
    // span instead.
    let sql = schedule_to_close_timeout_query();
    assert!(
        sql.contains("PAUSED"),
        "must exclude tasks whose owning execution is PAUSED"
    );
    assert!(
        sql.contains("harvest_workflow_executions"),
        "must consult the owning execution's state"
    );
    assert!(
        sql.contains("NOT EXISTS"),
        "an orphan task (NULL workflow_exec_id) must remain enforceable"
    );
    // The in-flight enforcement reasons stay pause-blind on purpose.
    // Dispatched work runs to completion (issue #383), so a hung in-flight
    // activity of a paused execution must still time out.
    // schedule_to_start has its own narrow frozen-row carve-out; the
    // dedicated test below covers it.
    assert!(!heartbeat_timeout_query().contains("PAUSED"));
    assert!(!start_to_close_timeout_query().contains("PAUSED"));
}

/// Each outbox claim query names its own family, and only its own.
///
/// The three come from one macro, so a transposed event type or
/// correlation key is the defect this catches. Every gate that runs the
/// SQL needs Postgres and the migration, so this runs in the default
/// lane instead.
#[test]
fn external_outbox_claim_queries_name_their_own_family() {
    let families = [
        (
            external_signal_outbox_claim_query(),
            "ExternalSignalRequested",
            "ExternalSignalDelivered",
            "ExternalSignalFailed",
            "signal_id",
        ),
        (
            external_cancel_outbox_claim_query(),
            "ExternalCancelRequested",
            "ExternalCancelDelivered",
            "ExternalCancelFailed",
            "cancel_id",
        ),
        // The await family resolves as `Resolved`, not `Delivered`.
        (
            external_await_outbox_claim_query(),
            "ExternalAwaitRequested",
            "ExternalAwaitResolved",
            "ExternalAwaitFailed",
            "await_id",
        ),
    ];

    let all_keys = ["signal_id", "cancel_id", "await_id"];
    for (sql, requested, first, second, key) in families {
        assert!(sql.contains("ev.event_type = p.request_type"), "{sql}");
        assert!(
            !sql.contains(&format!("ev.event_type = '{requested}'")),
            "a literal on the probe makes the history index usable: {sql}"
        );
        assert!(
            sql.contains(&format!("p.request_type = '{requested}'")),
            "{sql}"
        );
        assert!(
            sql.contains(&format!("IN ('{first}', '{second}')")),
            "{sql}"
        );
        for other in all_keys {
            let occurrences = sql.matches(&format!("'{other}'")).count();
            if other == key {
                assert!(occurrences > 0, "{requested} must key on {key}: {sql}");
            } else {
                assert_eq!(
                    occurrences, 0,
                    "{requested} must not mention {other}: {sql}"
                );
            }
        }
    }
}

/// The claim queries keep the four clauses their plan and their
/// concurrency contract depend on.
#[test]
fn external_outbox_claim_queries_keep_their_plan_pins() {
    for sql in [
        external_signal_outbox_claim_query(),
        external_cancel_outbox_claim_query(),
        external_await_outbox_claim_query(),
    ] {
        // Reads the pending table, not the request history.
        assert!(
            sql.contains("FROM harvest_external_outbox_pending p"),
            "{sql}"
        );
        // Pins the outer scan to the claim index, in drain order.
        assert!(
            sql.contains("ORDER BY p.requested_at, p.event_row_id"),
            "{sql}"
        );
        // Pins the executions lookup and the event lookup to correlated
        // probes. A plain join to the events lets the planner walk the
        // request history again.
        assert_eq!(sql.matches("JOIN LATERAL").count(), 2, "{sql}");
        assert!(sql.contains("WHERE ev.id = p.event_row_id"), "{sql}");
        // The outer event row carries no literal, so the history index
        // cannot serve it. The lock is on that row, at the top.
        assert!(
            sql.contains("JOIN harvest_events e ON e.id = unresolved.event_row_id WHERE"),
            "{}",
            sql.split_whitespace().collect::<Vec<_>>().join(" ")
        );
        // The event probe follows the executions probe.
        assert!(sql.contains("AND running.running_exec = 1"), "{sql}");
        // Keeps the resolution check an anti-join.
        assert!(sql.contains("NOT EXISTS"), "{sql}");
        assert!(!sql.contains("LEFT JOIN LATERAL"), "{sql}");
        // The concurrency contract the drain loop relies on.
        assert!(sql.contains("FOR UPDATE OF e SKIP LOCKED"), "{sql}");
    }
}

#[test]
fn workflow_history_ceiling_query_references_correct_columns() {
    let sql = workflow_history_ceiling_query();
    assert!(
        sql.contains("FROM harvest_workflow_executions"),
        "should query harvest_workflow_executions"
    );
    assert!(
        sql.contains("state = 'RUNNING'"),
        "should filter to RUNNING executions only"
    );
    assert!(
        sql.contains("harvest_events"),
        "should consult the durable event log"
    );
    assert!(
        sql.contains("event_count >= $1"),
        "should filter on the operator-supplied ceiling bind"
    );
}

/// The correlated `harvest_events` event-count subquery must appear
/// exactly once in `workflow_history_ceiling_query()`. That is one
/// `MATERIALIZED` CTE definition. The reported `event_count` column and
/// the `WHERE event_count >= $1` filter both reference it, with no second
/// evaluation. Two occurrences would mean a regression. The query would
/// evaluate the correlated `COUNT(*)` once per RUNNING row for the filter,
/// and again for the projection. `docs/performance-history-ceiling.md`
/// measures and fixes exactly that shape.
#[test]
fn workflow_history_ceiling_query_counts_events_exactly_once_per_row() {
    let sql = workflow_history_ceiling_query();
    assert_eq!(
        sql.matches("SELECT COUNT(*) FROM harvest_events").count(),
        1,
        "the correlated event-count subquery must be written exactly \
         once; got:\n{sql}"
    );
    assert!(
        sql.contains("MATERIALIZED"),
        "the event-count CTE must be MATERIALIZED so Postgres cannot \
         pull it up and re-duplicate the correlated subquery at each \
         reference site (SELECT list + WHERE clause); got:\n{sql}"
    );
}

#[test]
fn schedule_to_start_timeout_query_excludes_only_frozen_paused_rows() {
    // Issue #609: the pause-aware ScheduleToClose treatment created a
    // frozen state. A PENDING row of a PAUSED execution is past its
    // unshifted schedule_to_close deadline, and unclaimable until resume
    // shifts it. The ScheduleToStart scanner must spare exactly those
    // frozen rows, and ONLY those. Activities are not pause-gated. So an
    // unfrozen pending activity of a paused execution is still claimable.
    // Its schedule_to_start signal (worker capacity) stays genuine and
    // stays enforced.
    let sql = schedule_to_start_timeout_query();
    assert!(
        sql.contains("PAUSED"),
        "frozen rows of paused executions must be spared"
    );
    assert!(
        sql.contains("schedule_to_close_at IS NOT NULL")
            && sql.contains("schedule_to_close_at <= NOW()"),
        "the exclusion must be scoped to rows past their (unshifted) \
         cross-retry deadline — never a blanket paused-execution exclusion"
    );
    assert!(
        sql.contains("NOT ("),
        "the frozen-row predicate must negate the full conjunction so a \
         claimable (unfrozen) row of a paused execution stays enforceable"
    );
    assert!(
        sql.contains("EXISTS"),
        "the freeze requires the owning execution to actually be PAUSED"
    );
}

// ── locked PAUSED re-check (issue #609) ─────────────────────────────────

#[test]
fn pause_recheck_never_suppresses_a_running_execution() {
    let now = Timestamp::now();
    let elapsed = Some(now - jiff::SignedDuration::from_mins(1));
    for reason in [
        TimeoutReason::Heartbeat,
        TimeoutReason::StartToClose,
        TimeoutReason::ScheduleToStart,
        TimeoutReason::ScheduleToClose,
    ] {
        assert!(
            !pause_suppresses_timeout_enforcement(&reason, "RUNNING", elapsed, now),
            "{reason} must enforce normally against a RUNNING execution"
        );
    }
}

#[test]
fn pause_recheck_suppresses_schedule_to_close_while_paused() {
    // The scanner-path race: a pause can commit after the scan snapshot,
    // or while enforcement waits on the execution row lock. It suspends
    // the cross-retry deadline clock. So ScheduleToClose enforcement must
    // always yield to it.
    let now = Timestamp::now();
    assert!(pause_suppresses_timeout_enforcement(
        &TimeoutReason::ScheduleToClose,
        "PAUSED",
        Some(now - jiff::SignedDuration::from_mins(1)),
        now
    ));
    // The external-task path carries no separate row deadline argument —
    // the blanket ScheduleToClose suppression must not depend on it.
    assert!(pause_suppresses_timeout_enforcement(
        &TimeoutReason::ScheduleToClose,
        "PAUSED",
        None,
        now
    ));
}

#[test]
fn pause_recheck_suppresses_schedule_to_start_only_for_frozen_rows() {
    // A row unfrozen at scan time (execution RUNNING) can become frozen
    // (pause commits + deadline elapses) before enforcement locks the
    // row. The re-check must spare exactly the now-frozen row, and only
    // it. An unfrozen pending row of a paused execution stays claimable
    // by design, so its schedule-to-start signal stays enforced.
    let now = Timestamp::now();
    assert!(
        pause_suppresses_timeout_enforcement(
            &TimeoutReason::ScheduleToStart,
            "PAUSED",
            Some(now - jiff::SignedDuration::from_secs(1)),
            now
        ),
        "frozen (deadline elapsed) rows must be spared"
    );
    assert!(
        !pause_suppresses_timeout_enforcement(
            &TimeoutReason::ScheduleToStart,
            "PAUSED",
            Some(now + jiff::SignedDuration::from_mins(10)),
            now
        ),
        "an unfrozen row (deadline still ahead) stays enforced"
    );
    assert!(
        !pause_suppresses_timeout_enforcement(&TimeoutReason::ScheduleToStart, "PAUSED", None, now),
        "a row with no cross-retry deadline can never be frozen"
    );
}

#[test]
fn pause_recheck_keeps_in_flight_reasons_pause_blind() {
    // Already-dispatched work runs to completion under pause (issue
    // #383): a hung in-flight activity of a paused execution still times
    // out on its own merits.
    let now = Timestamp::now();
    let elapsed = Some(now - jiff::SignedDuration::from_mins(1));
    assert!(!pause_suppresses_timeout_enforcement(
        &TimeoutReason::Heartbeat,
        "PAUSED",
        elapsed,
        now
    ));
    assert!(!pause_suppresses_timeout_enforcement(
        &TimeoutReason::StartToClose,
        "PAUSED",
        elapsed,
        now
    ));
}

// ── external-task locked re-read verdict (issue #609, third bot-review
//    round: task-row-first lock ordering) ─────────────────────────────

#[test]
fn external_task_recheck_enforces_a_still_open_expired_row() {
    let now = Timestamp::now();
    assert!(
        external_task_timeout_still_due("PENDING", now - jiff::SignedDuration::from_secs(1), now),
        "a still-PENDING row past its deadline is an enforceable timeout"
    );
}

#[test]
fn external_task_recheck_skips_a_concurrently_resolved_row() {
    // A completion/failure that won the race after the scan snapshot must
    // make the scanner skip: no flip, no ActivityTimedOut, not counted.
    let now = Timestamp::now();
    let elapsed = now - jiff::SignedDuration::from_secs(1);
    for state in ["COMPLETED", "FAILED", "TIMED_OUT", "CANCELLED"] {
        assert!(
            !external_task_timeout_still_due(state, elapsed, now),
            "a {state} row must not be timed out a second time"
        );
    }
}

#[test]
fn external_task_recheck_skips_a_deadline_shifted_into_the_future() {
    // extend_deadline — or a resume's pause-span shift (issue #609) —
    // pushing schedule_to_close_at past NOW() after the scan snapshot
    // must make the scanner skip the row.
    let now = Timestamp::now();
    assert!(!external_task_timeout_still_due(
        "PENDING",
        now + jiff::SignedDuration::from_mins(5),
        now
    ));
    // Boundary: a deadline exactly at NOW() is not yet elapsed (the scan
    // itself uses a strict `<`).
    assert!(!external_task_timeout_still_due("PENDING", now, now));
}

#[test]
fn timeout_reason_schedule_to_close_maps_correctly() {
    assert_eq!(
        TimeoutReason::ScheduleToClose.to_string(),
        "ScheduleToClose"
    );
    assert_eq!(
        TimeoutReason::ScheduleToClose.timeout_type(),
        TimeoutType::ScheduleToClose
    );
    // Both RUNNING and PENDING are valid states for ScheduleToClose
    let states = expected_task_states_for_timeout(&TimeoutReason::ScheduleToClose);
    assert!(states.contains(&"RUNNING"), "RUNNING must be a valid state");
    assert!(states.contains(&"PENDING"), "PENDING must be a valid state");
    // Other reasons must NOT include both states
    let heartbeat_states = expected_task_states_for_timeout(&TimeoutReason::Heartbeat);
    assert_eq!(heartbeat_states, &["RUNNING"]);
    let sched_start_states = expected_task_states_for_timeout(&TimeoutReason::ScheduleToStart);
    assert_eq!(sched_start_states, &["PENDING"]);
}

#[test]
fn timeout_reason_display() {
    assert_eq!(TimeoutReason::Heartbeat.to_string(), "Heartbeat");
    assert_eq!(TimeoutReason::StartToClose.to_string(), "StartToClose");
    assert_eq!(
        TimeoutReason::ScheduleToStart.to_string(),
        "ScheduleToStart"
    );
}

#[test]
fn timeout_reason_equality() {
    assert_eq!(TimeoutReason::Heartbeat, TimeoutReason::Heartbeat);
    assert_ne!(TimeoutReason::Heartbeat, TimeoutReason::StartToClose);
}

// ── Workflow execution timeout query tests (issue #243) ──────────────────

#[test]
fn workflow_execution_timeout_query_references_correct_table_and_columns() {
    let sql = workflow_execution_timeout_query();
    assert!(
        sql.contains("harvest_workflow_executions"),
        "must query harvest_workflow_executions"
    );
    assert!(sql.contains("RUNNING"), "must filter for RUNNING state");
    assert!(
        sql.contains("deadline_at"),
        "must reference deadline_at column"
    );
    assert!(sql.contains("NOW()"), "must compare against NOW()");
}

// ── Chain-scoped lifetime cap tests (issue #617) ─────────────────────────

#[test]
fn chain_timeout_query_includes_the_chain_deadline_disjunct() {
    let sql = workflow_execution_timeout_query();
    // Must still enforce the per-run deadline (issue #243)…
    assert!(
        sql.contains("deadline_at IS NOT NULL"),
        "must still reference the per-run deadline_at"
    );
    // …AND the chain deadline disjunct (issue #617).
    assert!(
        sql.contains("chain_deadline_at IS NOT NULL"),
        "must reference chain_deadline_at IS NOT NULL"
    );
    assert!(
        sql.contains("chain_deadline_at < NOW()"),
        "must compare chain_deadline_at against NOW()"
    );
    assert!(
        sql.contains(" OR "),
        "the two deadlines must be OR'd so either can fire"
    );
}

#[test]
fn effective_chain_timeout_truth_table() {
    use jiff::SignedDuration;
    let w = SignedDuration::from_hours(10);
    let c = SignedDuration::from_hours(3);
    // both → min
    assert_eq!(effective_chain_timeout(Some(w), Some(c)), Some(c));
    assert_eq!(
        effective_chain_timeout(Some(c), Some(w)),
        Some(c),
        "min is symmetric"
    );
    // only workflow → workflow
    assert_eq!(effective_chain_timeout(Some(w), None), Some(w));
    // only ceiling → ceiling (the #243 divergence: ceiling doubles as a default)
    assert_eq!(effective_chain_timeout(None, Some(c)), Some(c));
    // neither → None
    assert_eq!(effective_chain_timeout(None, None), None);
}

#[test]
fn classify_workflow_timeout_chain_takes_precedence() {
    use jiff::{SignedDuration, Timestamp};
    let now = Timestamp::now();
    let run = now - SignedDuration::from_secs(10);
    let chain = now - SignedDuration::from_secs(5);
    // Both fired → chain wins (precedence).
    let (fired, kind) = classify_workflow_timeout(Some(run), Some(chain), now).unwrap();
    assert_eq!(kind, TimeoutKind::Chain);
    assert_eq!(fired, chain);
}

#[test]
fn classify_workflow_timeout_run_only() {
    use jiff::{SignedDuration, Timestamp};
    let now = Timestamp::now();
    let run = now - SignedDuration::from_secs(10);
    // Chain deadline in the future (not fired) → run wins.
    let future_chain = now + SignedDuration::from_hours(1);
    let (fired, kind) = classify_workflow_timeout(Some(run), Some(future_chain), now).unwrap();
    assert_eq!(kind, TimeoutKind::Run);
    assert_eq!(fired, run);
    // No chain deadline at all → run wins.
    let (fired2, kind2) = classify_workflow_timeout(Some(run), None, now).unwrap();
    assert_eq!(kind2, TimeoutKind::Run);
    assert_eq!(fired2, run);
}

#[test]
fn classify_workflow_timeout_chain_only_does_not_panic() {
    use jiff::{SignedDuration, Timestamp};
    let now = Timestamp::now();
    let chain = now - SignedDuration::from_secs(5);
    // A chain-only expiry has no per-run deadline_at — must NOT panic.
    let (fired, kind) = classify_workflow_timeout(None, Some(chain), now).unwrap();
    assert_eq!(kind, TimeoutKind::Chain);
    assert_eq!(fired, chain);
}

// Issue #1821: a scanned row with no fired deadline must not panic the scanner.
#[test]
fn classify_workflow_timeout_without_a_fired_deadline_does_not_panic_1821() {
    let now = Timestamp::now();
    let future = now + jiff::SignedDuration::from_hours(1);
    for (run, chain) in [
        (None, None),
        (None, Some(future)),
        (Some(future), None),
        (Some(future), Some(future)),
        (Some(now), None),
    ] {
        let result = std::panic::catch_unwind(|| classify_workflow_timeout(run, chain, now));
        assert_eq!(result.ok(), Some(None), "run={run:?} chain={chain:?}");
    }
    let past = now - jiff::SignedDuration::from_secs(1);
    let fired = classify_workflow_timeout(Some(future), Some(past), now);
    assert_eq!(fired, Some((past, TimeoutKind::Chain)));
}

#[test]
fn chain_deadline_checked_add_overflow_yields_none_not_panic() {
    use jiff::{SignedDuration, Timestamp};
    // Because the chain ceiling doubles as the effective value (AC4), an
    // absurd operator ceiling can reach `SignedDuration::MAX`, and
    // `effective_chain_timeout(None, ceiling)` returns it verbatim.
    let effective = effective_chain_timeout(None, Some(SignedDuration::MAX));
    assert_eq!(effective, Some(SignedDuration::MAX));
    // The start path adds it to the start instant with `checked_add`.
    // An overflow then yields `None` (no chain cap), not a panic. The
    // fresh-start / reset / child sites do exactly that.
    let start = Timestamp::now();
    let chain_deadline_at = effective.and_then(|d| start.checked_add(d).ok());
    assert_eq!(
        chain_deadline_at, None,
        "SignedDuration::MAX must overflow to None, never panic"
    );
    // A sane duration must still produce a deadline.
    let sane = effective_chain_timeout(None, Some(SignedDuration::from_hours(1)));
    let ok = sane.and_then(|d| start.checked_add(d).ok());
    assert!(
        ok.is_some(),
        "a representable chain cap must yield a deadline"
    );
}

#[test]
fn chain_timeout_metric_has_correct_name() {
    assert_eq!(
        crate::telemetry::METRIC_WORKFLOW_CHAIN_TIMEOUT,
        "harvest.workflow.chain_timeout"
    );
}

#[test]
fn record_workflow_chain_timeout_is_callable_on_no_op_recorder() {
    use crate::telemetry::MetricsRecorder;
    struct NoOp;
    impl MetricsRecorder for NoOp {}
    NoOp.record_workflow_chain_timeout("my_workflow", "default");
}

#[test]
fn timeout_type_workflow_chain_has_distinct_display() {
    use crate::error::TimeoutType;
    // Consistent with every sibling variant, Display renders the variant name.
    assert_eq!(TimeoutType::WorkflowChain.to_string(), "WorkflowChain");
    assert_ne!(
        TimeoutType::WorkflowChain.to_string(),
        TimeoutType::WorkflowExecution.to_string()
    );
}

// ── Soft SLA breach scanner tests (issue #487) ────────────────────────────

#[test]
fn sla_breached_metric_has_correct_name() {
    assert_eq!(
        crate::telemetry::METRIC_WORKFLOW_SLA_BREACHED,
        "harvest.workflow.sla_breached"
    );
}

#[test]
fn record_workflow_sla_breach_is_callable_on_no_op_recorder() {
    use crate::telemetry::MetricsRecorder;
    struct NoOp;
    impl MetricsRecorder for NoOp {}
    // Must not panic; default no-op implementation.
    NoOp.record_workflow_sla_breach("my_workflow", "default");
}

#[test]
fn sla_breach_spy_records_one_call_per_breach() {
    use std::sync::Mutex;

    #[derive(Default)]
    struct SpyRecorder {
        breaches: Mutex<Vec<(String, String)>>,
    }
    impl crate::telemetry::MetricsRecorder for SpyRecorder {
        fn record_workflow_sla_breach(&self, workflow_name: &str, queue: &str) {
            self.breaches
                .lock()
                .unwrap()
                .push((workflow_name.to_owned(), queue.to_owned()));
        }
    }

    let spy = SpyRecorder::default();
    spy.record_workflow_sla_breach("slow_workflow", "priority-queue");
    spy.record_workflow_sla_breach("slow_workflow", "priority-queue");

    let b = spy.breaches.lock().unwrap().clone();
    assert_eq!(b.len(), 2, "spy records every call; idempotency is DB-side");
    assert_eq!(
        b[0],
        ("slow_workflow".to_owned(), "priority-queue".to_owned())
    );
}
