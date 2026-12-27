//! Unit tests of the telemetry module.

use super::*;
use std::any::Any;
use std::sync::Arc;

// -----------------------------------------------------------------------
// Spec-mandated constants and the replay-aware carrier shape of
// docs/adr/0001-otel-trace-contract.md
// -----------------------------------------------------------------------

#[test]
fn span_attribute_constants_have_correct_names() {
    // The OTel trace contract ADR mandates these exact attribute keys.
    assert_eq!(ATTR_WORKFLOW_ID, "harvest.workflow.id");
    assert_eq!(ATTR_EXECUTION_ID, "harvest.execution.id");
    assert_eq!(ATTR_SHARD_ID, "harvest.shard.id");
    assert_eq!(ATTR_ACTIVITY_NAME, "harvest.activity.name");
    assert_eq!(ATTR_ATTEMPT, "harvest.attempt");
    assert_eq!(ATTR_QUEUE, "harvest.queue");
    assert_eq!(ATTR_REPLAY, "harvest.replay");
}

#[test]
fn metric_name_constants_have_correct_names() {
    // OTel semantic naming: instrument.noun (dot-separated).
    assert_eq!(METRIC_WORKFLOW_STARTED, "harvest.workflow.started");
    assert_eq!(METRIC_WORKFLOW_DURATION, "harvest.workflow.duration");
    assert_eq!(
        METRIC_WORKFLOW_HISTORY_SIZE,
        "harvest.workflow.history_size"
    );
    assert_eq!(
        METRIC_WORKFLOW_CONTINUE_AS_NEW,
        "harvest.workflow.continue_as_new"
    );
    assert_eq!(METRIC_ACTIVITY_DURATION, "harvest.activity.duration");
    assert_eq!(METRIC_TIMER_STARTED, "harvest.timer.started");
    assert_eq!(METRIC_QUEUE_DEPTH, "harvest.queue.depth");
    assert_eq!(METRIC_DLQ_ENTRIES, "harvest.dlq.entries");
    assert_eq!(METRIC_SCHEDULE_RUNS, "harvest.schedule.runs");
    assert_eq!(METRIC_SCHEDULE_SKIPPED, "harvest.schedule.skipped");
    assert_eq!(
        METRIC_SCHEDULE_DECISION_WRITE_FAILED,
        "harvest.schedule.decision_write_failed"
    );
    assert_eq!(METRIC_RETENTION_DELETED, "harvest.retention.deleted");
    // issue #811: latest-wins concurrency supersede counter.
    assert_eq!(
        METRIC_CONCURRENCY_SUPERSEDED,
        "harvest.concurrency.superseded"
    );
    assert_eq!(METRIC_SUMMARY_DELETED, "harvest.retention.summary_deleted");
    assert_eq!(
        METRIC_RATE_LIMIT_BUCKETS_DELETED,
        "harvest.retention.rate_limit_buckets_deleted"
    );
    assert_eq!(
        METRIC_TERMINAL_TASKS_DELETED,
        "harvest.retention.terminal_tasks_deleted"
    );
    assert_eq!(METRIC_PAYLOAD_ORPHANS, "harvest.retention.payload_orphans");
    // issue #618: exempt-by-design start producers increment this counter.
    assert_eq!(METRIC_ADMISSION_BYPASSED, "harvest.admission.bypassed");
    assert_eq!(METRIC_LABEL_PRODUCER, "producer");
    assert_eq!(METRIC_WORKFLOW_TIMEOUT, "harvest.workflow.timeout");
    assert_eq!(
        METRIC_WORKFLOW_CHAIN_TIMEOUT,
        "harvest.workflow.chain_timeout"
    );
    assert_eq!(METRIC_TASK_QUARANTINED, "harvest.task.quarantined");
    assert_eq!(
        METRIC_WORKFLOW_NON_DETERMINISM,
        "harvest.workflow.non_determinism"
    );
    assert_eq!(
        METRIC_WORKFLOW_ND_BLOCKED,
        "harvest.workflow.nondeterministic_block"
    );
    assert_eq!(
        METRIC_WORKFLOW_TASK_TIMEOUT,
        "harvest.workflow.task_timeout"
    );
    assert_eq!(
        METRIC_QUEUE_SCHEDULE_TO_START,
        "harvest.queue.schedule_to_start"
    );
    assert_eq!(
        METRIC_QUEUE_OLDEST_PENDING_AGE,
        "harvest.queue.oldest_pending_age"
    );
    assert_eq!(
        METRIC_COMPLETION_TRIGGER_FIRED,
        "harvest.completion_trigger.fires"
    );
    assert_eq!(
        METRIC_COMPLETION_TRIGGER_SKIPPED,
        "harvest.completion_trigger.skipped"
    );
    assert_eq!(METRIC_ACTIVITY_PANIC, "harvest.activity.panic");
    assert_eq!(METRIC_WORKFLOW_PANIC, "harvest.workflow.panic");
    // Synthetic liveness canary (issue #796) — distinct from #512 replay canary.
    assert_eq!(METRIC_CANARY_ROUNDTRIP, "harvest.canary.roundtrip");
    assert_eq!(METRIC_CANARY_SUCCESS, "harvest.canary.success");
    assert_eq!(METRIC_CANARY_FAILURE, "harvest.canary.failure");
}

/// Issue #1815: DB-pool, query-latency, poller and outlier metric names.
#[test]
fn saturation_metric_constants_have_correct_names() {
    assert_eq!(METRIC_DB_POOL_IN_USE, "harvest.db.pool.in_use");
    assert_eq!(METRIC_DB_POOL_IDLE, "harvest.db.pool.idle");
    assert_eq!(METRIC_DB_POOL_WAIT, "harvest.db.pool.wait_duration");
    assert_eq!(METRIC_DB_QUERY_DURATION, "harvest.db.query.duration");
    assert_eq!(METRIC_WORKER_POLLERS, "harvest.worker.pollers");
    assert_eq!(METRIC_WORKER_OUTLIER, "harvest.worker.outlier");
    assert_eq!(METRIC_LABEL_OP, "op");
    assert_eq!(METRIC_LABEL_DIMENSION, "dimension");
    let ops: Vec<&str> = DbOp::ALL.iter().map(|op| op.as_str()).collect();
    assert_eq!(ops, ["claim", "persist", "scan", "heartbeat"]);
}

/// Issue #1815: the new recorder methods have no-op defaults, so every
/// existing `MetricsRecorder` still compiles.
#[test]
fn record_saturation_metrics_have_noop_defaults() {
    let rec = NoOpMetrics;
    rec.record_db_pool(0, 3, 7);
    rec.record_db_pool_wait(0, 0.01);
    rec.record_db_query_duration(DbOp::Claim, 0, 0.002);
    rec.record_worker_pollers("default", 1);
    rec.record_worker_outlier(crate::worker_outlier::OutlierDimension::FailureRatio, true);
}

/// Issue #2248: the claim kind and persist phase labels are bounded.
#[test]
fn claim_kind_and_persist_phase_labels_are_bounded() {
    let kinds: Vec<&str> = ClaimKind::ALL.iter().map(|k| k.as_str()).collect();
    assert_eq!(kinds, ["workflow", "activity", "empty", "error"]);
    let phases: Vec<&str> = PersistPhase::ALL.iter().map(|p| p.as_str()).collect();
    assert_eq!(
        phases,
        ["fence", "events", "tasks", "notify", "commit", "other"]
    );
    assert_eq!(
        METRIC_DB_PERSIST_PHASE_DURATION,
        "harvest.db.persist.phase_duration"
    );
    assert_eq!(METRIC_LABEL_PHASE, "phase");
    assert_eq!(METRIC_LABEL_KIND, "kind");
}

/// A recorder that keeps the op of each query sample.
#[derive(Default)]
struct OpRecorder(std::sync::Mutex<Vec<DbOp>>);

impl MetricsRecorder for OpRecorder {
    fn record_db_query_duration(&self, op: DbOp, _shard: u16, _seconds: f64) {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(op);
    }
}

/// Issue #2248: a recorder written before the claim kind still sees
/// every claim as a `claim` query sample.
#[test]
fn a_claim_sample_reaches_an_old_recorder_as_a_claim_query() {
    let rec = OpRecorder::default();
    for kind in ClaimKind::ALL {
        rec.record_claim_duration(kind, 0, 0.001);
    }
    rec.record_persist_phase(PersistPhase::Commit, 0, 0.001);
    let ops = rec.0.lock().expect("ops").clone();
    assert_eq!(ops, [DbOp::Claim; 4], "a phase sample is no query sample");
    NoOpMetrics.record_claim_duration(ClaimKind::Empty, 0, 0.001);
    NoOpMetrics.record_persist_phase(PersistPhase::Fence, 0, 0.001);
}

/// Issue #2248: `other` is the rest of the total, and the phases add up
/// to the total.
#[test]
fn a_persist_breakdown_adds_up_to_its_total() {
    let parts = persist_phase_breakdown(0.010, [0.001, 0.002, 0.003, 0.0005], 0.0015);
    let get = |phase: PersistPhase| {
        parts
            .iter()
            .find(|(p, _)| *p == phase)
            .map(|(_, s)| *s)
            .expect("each phase is present")
    };
    assert_eq!(parts.len(), PersistPhase::ALL.len());
    assert!((get(PersistPhase::Fence) - 0.001).abs() < 1e-12);
    assert!((get(PersistPhase::Commit) - 0.0015).abs() < 1e-12);
    assert!((get(PersistPhase::Other) - 0.002).abs() < 1e-12);
    let sum: f64 = parts.iter().map(|(_, s)| s).sum();
    assert!((sum - 0.010).abs() < 1e-12, "{sum}");
}

/// Clock jitter can make the parts exceed the total. `other` then reads
/// zero, never a negative time.
#[test]
fn a_persist_breakdown_never_reports_a_negative_rest() {
    let parts = persist_phase_breakdown(0.001, [0.001, 0.0, 0.0, 0.0], 0.0001);
    let other = parts
        .iter()
        .find(|(p, _)| *p == PersistPhase::Other)
        .map(|(_, s)| *s);
    assert_eq!(other, Some(0.0));
}

proptest::proptest! {
    /// Each part is not negative. When the timed parts fit in the total,
    /// the parts add up to the total.
    #[test]
    fn persist_breakdown_bounds(
        total in 0.0f64..1.0,
        timed in proptest::array::uniform4(0.0f64..0.3),
        commit in 0.0f64..0.3,
    ) {
        let parts = persist_phase_breakdown(total, timed, commit);
        proptest::prop_assert!(parts.iter().all(|(_, s)| *s >= 0.0));
        let measured: f64 = timed.iter().sum::<f64>() + commit;
        let sum: f64 = parts.iter().map(|(_, s)| s).sum();
        proptest::prop_assert!((sum - total.max(measured)).abs() < 1e-9);
    }
}

#[test]
fn record_canary_metrics_have_noop_defaults() {
    // Synthetic liveness-canary metrics (issue #796) must exist as no-op
    // default trait methods so existing MetricsRecorder implementations
    // compile without changes. Labels are `queue` and `shard` only.
    let rec = NoOpMetrics;
    rec.record_canary_success("default", 0);
    rec.record_canary_failure("email", 2);
    rec.record_canary_roundtrip("default", 0, 0.42);
}

#[test]
fn record_handler_panic_has_noop_defaults() {
    // Contained-handler-panic counters (issue #782). Both must exist with a
    // no-op default body so existing MetricsRecorder implementations compile
    // without changes.
    let rec = NoOpMetrics;
    rec.record_activity_panic("send_email", "default");
    rec.record_workflow_panic("onboarding", "default");
}

#[test]
fn metric_update_duration_constant_has_correct_name() {
    // Issue #781: the admit→terminal latency histogram name is
    // family-consistent with the #1032 `harvest.update.*` counters.
    assert_eq!(METRIC_UPDATE_DURATION, "harvest.update.duration");
}

#[test]
fn record_update_duration_has_noop_default() {
    // Issue #781: the admit→terminal latency histogram must exist as a
    // no-op-default trait method so existing MetricsRecorder implementations
    // compile without changes. Outcome ∈ {completed, failed}.
    let rec = NoOpMetrics;
    rec.record_update_duration("onboarding", "set_priority", "default", "completed", 0.42);
    rec.record_update_duration("onboarding", "cancel", "default", "failed", 1.5);
}

#[test]
fn metric_label_constants_have_correct_names() {
    assert_eq!(METRIC_LABEL_WORKFLOW, "workflow");
    assert_eq!(METRIC_LABEL_WORKFLOW_TYPE, "workflow.type");
    assert_eq!(METRIC_LABEL_ACTIVITY, "activity");
    assert_eq!(METRIC_LABEL_QUEUE, "queue");
    assert_eq!(METRIC_LABEL_BUILD_ID, "build_id");
}

#[test]
fn resident_outcome_labels_are_stable_and_distinct() {
    // Dashboards and alerts key on these strings (issue #2007).
    let labels: Vec<&str> = ResidentOutcome::ALL.iter().map(|o| o.as_str()).collect();
    assert_eq!(
        labels,
        [
            "hit",
            "cold",
            "declined",
            "multi_await",
            "race",
            "mutex",
            "hot_swap",
            "blocked",
            "unsupported",
        ]
    );
    assert_eq!(METRIC_WORKFLOW_RESIDENT, "harvest.workflow.resident");
    assert_eq!(
        METRIC_WORKFLOW_RESIDENT_DURATION,
        "harvest.workflow.resident.duration"
    );
    assert_eq!(METRIC_WORKFLOW_DISK_CACHE, "harvest.workflow.disk_cache");
    assert_eq!(ResidentOutcome::MultiAwait.to_string(), "multi_await");
    // An exhaustive match: a new variant must join `ALL`.
    for outcome in ResidentOutcome::ALL {
        match outcome {
            ResidentOutcome::Hit
            | ResidentOutcome::Cold
            | ResidentOutcome::Declined
            | ResidentOutcome::MultiAwait
            | ResidentOutcome::Race
            | ResidentOutcome::Mutex
            | ResidentOutcome::HotSwap
            | ResidentOutcome::Blocked
            | ResidentOutcome::Unsupported => {}
        }
    }
}

// -----------------------------------------------------------------------
// harvest.workflow.terminal counter (issue #519)
// -----------------------------------------------------------------------

#[test]
fn metric_workflow_terminal_constant_has_correct_name() {
    // The terminal counter name is specified by ADR-0001 §7 naming convention.
    assert_eq!(METRIC_WORKFLOW_TERMINAL, "harvest.workflow.terminal");
}

#[test]
fn workflow_status_terminal_variants_stringify_correctly() {
    // Outcome label values for the terminal counter are
    // bounded: completed | failed | cancelled | timed_out | terminated | continued_as_new
    assert_eq!(WorkflowStatus::Cancelled.as_str(), "cancelled");
    assert_eq!(WorkflowStatus::TimedOut.as_str(), "timed_out");
    assert_eq!(WorkflowStatus::Terminated.as_str(), "terminated");
}

#[test]
fn workflow_status_suspended_is_not_a_terminal_counter_outcome() {
    // Suspended executor cycles must NOT increment the terminal counter.
    let terminal_outcomes = [
        WorkflowStatus::Completed.as_str(),
        WorkflowStatus::Failed.as_str(),
        WorkflowStatus::Cancelled.as_str(),
        WorkflowStatus::TimedOut.as_str(),
        WorkflowStatus::Terminated.as_str(),
        WorkflowStatus::ContinuedAsNew.as_str(),
    ];
    assert!(
        !terminal_outcomes.contains(&WorkflowStatus::Suspended.as_str()),
        "Suspended must not appear in the terminal outcome label set; \
         a suspended executor cycle does not mark a workflow as terminal"
    );
}

#[test]
fn record_workflow_terminal_has_noop_default() {
    // MetricsRecorder::record_workflow_terminal must exist with a no-op
    // default body so existing MetricsRecorder implementations compile
    // without changes.
    let rec = NoOpMetrics;
    rec.record_workflow_terminal("onboarding", "default", WorkflowStatus::Completed);
    rec.record_workflow_terminal("onboarding", "default", WorkflowStatus::Failed);
    rec.record_workflow_terminal("onboarding", "default", WorkflowStatus::Cancelled);
    rec.record_workflow_terminal("onboarding", "default", WorkflowStatus::TimedOut);
    rec.record_workflow_terminal("onboarding", "default", WorkflowStatus::Terminated);
    rec.record_workflow_terminal("onboarding", "default", WorkflowStatus::ContinuedAsNew);
    // Calling for Suspended is allowed by the type system but callers
    // must never do so in practice (enforced by worker.rs call sites).
}

#[test]
fn record_workflow_terminal_fires_once_per_distinct_outcome() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[derive(Default)]
    struct TerminalCounter(AtomicUsize);

    impl MetricsRecorder for TerminalCounter {
        fn record_workflow_terminal(&self, _wf: &str, _q: &str, outcome: WorkflowStatus) {
            // The counter should fire exactly once per terminal outcome
            // and never for Suspended.
            assert!(
                !matches!(outcome, WorkflowStatus::Suspended),
                "record_workflow_terminal must not be called with Suspended"
            );
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    let counter = Arc::new(TerminalCounter::default());
    for outcome in [
        WorkflowStatus::Completed,
        WorkflowStatus::Failed,
        WorkflowStatus::Cancelled,
        WorkflowStatus::TimedOut,
        WorkflowStatus::Terminated,
        WorkflowStatus::ContinuedAsNew,
    ] {
        counter.record_workflow_terminal("wf", "q", outcome);
    }
    assert_eq!(
        counter.0.load(Ordering::SeqCst),
        6,
        "should emit once for each of the 6 terminal outcomes"
    );
}

#[test]
fn emit_concurrency_superseded_skips_canary_and_records_business_workflows() {
    // Issue #811 AC7: the counter fires exactly once per superseded run,
    // carrying the SUPERSEDED run's workflow name. Canary probes are
    // excluded, mirroring `emit_workflow_terminal`, so the synthetic
    // liveness canary can never move a business-facing counter.
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[derive(Default)]
    struct SupersededCounter(AtomicUsize, std::sync::Mutex<Vec<String>>);
    impl MetricsRecorder for SupersededCounter {
        fn record_concurrency_superseded(&self, workflow: &str) {
            self.0.fetch_add(1, Ordering::SeqCst);
            self.1.lock().unwrap().push(workflow.to_owned());
        }
    }

    let counter = Arc::new(SupersededCounter::default());

    // An empty list (the overwhelmingly common `Defer` path) emits nothing.
    emit_concurrency_superseded(counter.as_ref(), &[]);
    assert_eq!(counter.0.load(Ordering::SeqCst), 0);

    // A canary probe records NOTHING.
    emit_concurrency_superseded(
        counter.as_ref(),
        &[
            crate::canary::CANARY_WORKFLOW_NAME_PREFIX.to_owned(),
            "__harvest_canary_probe__default".to_owned(),
        ],
    );
    assert_eq!(
        counter.0.load(Ordering::SeqCst),
        0,
        "a canary probe must never increment harvest.concurrency.superseded"
    );

    // Business workflows emit exactly once per superseded run, in order,
    // including the same name twice when limit = N sheds two runs.
    emit_concurrency_superseded(
        counter.as_ref(),
        &[
            "doc_index".to_owned(),
            "doc_index".to_owned(),
            "checkout".to_owned(),
        ],
    );
    assert_eq!(counter.0.load(Ordering::SeqCst), 3);
    assert_eq!(
        counter.1.lock().unwrap().as_slice(),
        &["doc_index", "doc_index", "checkout"],
        "the counter must carry the superseded run's workflow name, once per run"
    );

    // Also works through a `&*Arc<dyn MetricsRecorder>` erased reference.
    let erased: Arc<dyn MetricsRecorder> = counter.clone();
    emit_concurrency_superseded(&*erased, &["billing".to_owned()]);
    assert_eq!(counter.0.load(Ordering::SeqCst), 4);
}

#[test]
fn emit_workflow_terminal_skips_canary_and_records_business_workflows() {
    // Issue #796 AC8: the single choke point routes the terminal of a
    // business workflow to `record_workflow_terminal`. It skips a
    // synthetic-liveness canary probe entirely. So a canary can never leak
    // into `harvest.workflow.terminal`, whichever terminal path it reaches.
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[derive(Default)]
    struct TerminalCounter(AtomicUsize);
    impl MetricsRecorder for TerminalCounter {
        fn record_workflow_terminal(&self, _wf: &str, _q: &str, _outcome: WorkflowStatus) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    let counter = Arc::new(TerminalCounter::default());

    // A canary probe (any per-queue name) records NOTHING.
    for canary in [
        crate::canary::CANARY_WORKFLOW_NAME_PREFIX,
        "__harvest_canary_probe__default",
        "__harvest_canary_probe__email",
    ] {
        emit_workflow_terminal(counter.as_ref(), canary, "default", WorkflowStatus::Failed);
    }
    assert_eq!(
        counter.0.load(Ordering::SeqCst),
        0,
        "a canary probe must never increment harvest.workflow.terminal"
    );

    // An ordinary business workflow records once per call.
    emit_workflow_terminal(
        counter.as_ref(),
        "onboarding",
        "default",
        WorkflowStatus::Completed,
    );
    emit_workflow_terminal(counter.as_ref(), "checkout", "q", WorkflowStatus::Cancelled);
    assert_eq!(
        counter.0.load(Ordering::SeqCst),
        2,
        "business workflows must still increment harvest.workflow.terminal"
    );

    // Also works through a `&*Arc<dyn MetricsRecorder>` erased reference.
    let erased: Arc<dyn MetricsRecorder> = counter.clone();
    emit_workflow_terminal(&*erased, "billing", "default", WorkflowStatus::TimedOut);
    assert_eq!(counter.0.load(Ordering::SeqCst), 3);
}

#[test]
fn execution_id_is_not_a_parameter_of_record_workflow_terminal() {
    // ADR-0001 §7 cardinality rule: execution.id is span-only.
    // This test verifies by construction that record_workflow_terminal
    // accepts only (workflow_name, queue, outcome) — no execution id.
    let rec: Arc<dyn MetricsRecorder> = Arc::new(NoOpMetrics);
    rec.record_workflow_terminal("billing", "default", WorkflowStatus::Completed);
    // If execution.id were a parameter the call above would require an
    // extra UUID argument and this test would fail to compile.
}

// ── Activity attempt + retry counter tests (issue #528) ─────────────

#[test]
fn metric_activity_attempts_constant_has_correct_name() {
    assert_eq!(METRIC_ACTIVITY_ATTEMPTS, "harvest.activity.attempts");
}

#[test]
fn metric_activity_retries_constant_has_correct_name() {
    assert_eq!(METRIC_ACTIVITY_RETRIES, "harvest.activity.retries");
}

#[test]
fn record_activity_attempt_has_noop_default() {
    // MetricsRecorder::record_activity_attempt must exist with a no-op
    // default body so existing implementations compile without changes.
    let rec = NoOpMetrics;
    rec.record_activity_attempt("send_email", "default", ActivityStatus::Completed);
    rec.record_activity_attempt("send_email", "default", ActivityStatus::Failed);
}

#[test]
fn record_activity_retried_has_noop_default() {
    let rec = NoOpMetrics;
    rec.record_activity_retried("send_email", "default");
}

#[test]
fn execution_id_is_not_a_parameter_of_record_activity_attempt() {
    // ADR-0001 §7 cardinality rule: execution.id / activity.id are span-only.
    // Verifies by construction: the method only accepts activity_name, queue, outcome.
    let rec: Arc<dyn MetricsRecorder> = Arc::new(NoOpMetrics);
    rec.record_activity_attempt("charge_card", "billing", ActivityStatus::Completed);
}

#[test]
fn activity_status_outcome_values_are_bounded() {
    // outcome label is low-cardinality: exactly "completed" and "failed".
    assert_eq!(ActivityStatus::Completed.as_str(), "completed");
    assert_eq!(ActivityStatus::Failed.as_str(), "failed");
}

#[test]
fn record_activity_attempt_fires_for_both_outcomes() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[derive(Default)]
    struct AttemptCounter {
        completed: AtomicUsize,
        failed: AtomicUsize,
    }

    impl MetricsRecorder for AttemptCounter {
        fn record_activity_attempt(&self, _activity: &str, _queue: &str, outcome: ActivityStatus) {
            match outcome {
                ActivityStatus::Completed => {
                    self.completed.fetch_add(1, Ordering::SeqCst);
                }
                ActivityStatus::Failed => {
                    self.failed.fetch_add(1, Ordering::SeqCst);
                }
            }
        }
    }

    let counter = AttemptCounter::default();
    counter.record_activity_attempt("act", "q", ActivityStatus::Completed);
    counter.record_activity_attempt("act", "q", ActivityStatus::Completed);
    counter.record_activity_attempt("act", "q", ActivityStatus::Failed);
    assert_eq!(counter.completed.load(Ordering::SeqCst), 2);
    assert_eq!(counter.failed.load(Ordering::SeqCst), 1);
}

#[test]
fn record_activity_retried_fires_per_retry_scheduled() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[derive(Default)]
    struct RetryCounter(AtomicUsize);

    impl MetricsRecorder for RetryCounter {
        fn record_activity_retried(&self, _activity: &str, _queue: &str) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    let counter = RetryCounter::default();
    counter.record_activity_retried("send_email", "default");
    counter.record_activity_retried("send_email", "default");
    counter.record_activity_retried("send_email", "default");
    assert_eq!(
        counter.0.load(Ordering::SeqCst),
        3,
        "retry counter should fire once per retry scheduled"
    );
}

// ── Workflow-task timeout metric tests (issue #494) ───────────────────

#[test]
fn record_workflow_task_timeout_has_noop_default() {
    // MetricsRecorder::record_workflow_task_timeout must exist with a
    // no-op default so existing implementations compile without changes.
    let rec = NoOpMetrics;
    rec.record_workflow_task_timeout("onboarding", "default");
}

#[test]
fn execution_id_is_not_a_parameter_of_record_workflow_task_timeout() {
    // ADR-0001 §7 cardinality rule: execution.id is span-only.
    let rec: Arc<dyn MetricsRecorder> = Arc::new(NoOpMetrics);
    rec.record_workflow_task_timeout("billing", "default");
}

#[test]
fn replay_carrier_strips_traceparent_and_preserves_link() {
    // Per spec: replay spans MUST NOT be parented to the original
    // (potentially expired) trace — they link to it instead.
    let original = TraceContextCarrier::from_traceparent(
        "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01",
    );
    let replay = original.into_replay_context();
    assert!(
        replay.traceparent.is_none(),
        "replay carrier must not carry original traceparent as parent"
    );
    assert_eq!(
        replay.link_traceparent.as_deref(),
        Some("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"),
        "replay carrier must preserve original as a span link"
    );
    assert!(
        replay.is_replay,
        "replay carrier must be flagged harvest.replay = true"
    );
}

#[test]
fn non_replay_carrier_has_is_replay_false_and_no_link() {
    let carrier = TraceContextCarrier::from_traceparent("00-abcd-ef01-01");
    assert!(!carrier.is_replay);
    assert!(carrier.link_traceparent.is_none());
}

#[test]
fn replay_carrier_from_empty_original_has_no_link() {
    let empty = TraceContextCarrier::default();
    let replay = empty.into_replay_context();
    assert!(replay.traceparent.is_none());
    assert!(
        replay.link_traceparent.is_none(),
        "no link when original had no traceparent"
    );
    assert!(replay.is_replay);
}

#[test]
fn replay_carrier_roundtrips_through_json() {
    let original = TraceContextCarrier::from_traceparent(
        "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01",
    );
    let replay = original.into_replay_context();
    // A replay carrier must still serialise / deserialise so it can
    // travel on harvest_task_queue.trace_context.
    let json = replay.to_json().expect("replay carrier serialises");
    let decoded = TraceContextCarrier::from_json(&json).expect("valid JSON roundtrips");
    assert!(decoded.is_replay);
    assert_eq!(
        decoded.link_traceparent.as_deref(),
        Some("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"),
    );
    assert!(decoded.traceparent.is_none());
}

#[test]
fn into_replay_context_on_already_replay_carrier_preserves_link() {
    // If into_replay_context() is called defensively on a carrier that is
    // already in replay form (traceparent=None, link_traceparent=Some),
    // the existing link must not be erased.
    let original = TraceContextCarrier::from_traceparent(
        "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01",
    );
    let replay = original.into_replay_context();
    // Call again — should be idempotent, link must survive.
    let replay2 = replay.into_replay_context();
    assert!(replay2.traceparent.is_none());
    assert!(replay2.is_replay);
    assert_eq!(
        replay2.link_traceparent.as_deref(),
        Some("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"),
        "double-converting a replay carrier must not erase the original link"
    );
}

#[test]
fn carrier_roundtrips_through_json() {
    let carrier = TraceContextCarrier {
        traceparent: Some("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01".to_string()),
        tracestate: Some("vendor=abc".to_string()),
        ..Default::default()
    };

    let json = carrier.to_json().expect("non-empty carrier serialises");
    let decoded = TraceContextCarrier::from_json(&json).expect("valid JSON roundtrips");
    assert_eq!(decoded, carrier);
}

#[test]
fn empty_carrier_refuses_to_serialise() {
    let carrier = TraceContextCarrier::default();
    assert!(carrier.is_empty());
    assert!(carrier.to_json().is_none());
}

#[test]
fn carrier_from_json_rejects_fully_empty_payload() {
    let payload = serde_json::json!({});
    assert!(TraceContextCarrier::from_json(&payload).is_none());
}

#[test]
fn carrier_from_json_rejects_wrong_shape() {
    let payload = serde_json::json!({"traceparent": 42});
    assert!(TraceContextCarrier::from_json(&payload).is_none());
}

#[test]
fn carrier_from_traceparent_helper() {
    let carrier = TraceContextCarrier::from_traceparent("00-abcd-ef01-01");
    assert_eq!(carrier.traceparent.as_deref(), Some("00-abcd-ef01-01"));
    assert!(carrier.tracestate.is_none());
}

// -----------------------------------------------------------------------
// record_dlq_entries and cardinality enforcement
// -----------------------------------------------------------------------

#[test]
fn dlq_entries_gauge_has_default_noop_impl() {
    // record_dlq_entries must exist on MetricsRecorder with (shard: u16, depth: u64).
    // METRIC_DLQ_ENTRIES is the registered constant. This verifies that it
    // is wired to a callable method with the right shape.
    let rec = NoOpMetrics;
    rec.record_dlq_entries(0, 0);
    rec.record_dlq_entries(1, 42);
}

#[test]
fn shard_stranded_pending_gauge_has_default_noop_impl() {
    // record_shard_stranded_pending must exist on MetricsRecorder with (shard: u16, count: u64).
    // METRIC_SHARD_STRANDED_PENDING is the constant; this verifies shape + no-op (issue #522).
    let rec = NoOpMetrics;
    rec.record_shard_stranded_pending(0, 0);
    rec.record_shard_stranded_pending(1, 42);
    assert_eq!(
        METRIC_SHARD_STRANDED_PENDING,
        "harvest.shard.stranded_pending"
    );
}

#[test]
fn replication_gauges_have_default_noop_impls_and_stable_names() {
    // Issue #954 AC4. Labelled `{shard}` only: the standby's
    // `application_name` is operator-chosen and therefore unbounded, so it
    // is deliberately NOT a label (ADR-0001 §7).
    let rec = NoOpMetrics;
    rec.record_replication_lag_seconds(0, 12.5);
    rec.record_replication_observable(0, false);
    rec.record_replication_lag_bytes(0, 4_096);
    rec.record_replication_standbys(0, 1);
    rec.record_replication_rpo_known(0, false);
    rec.record_shard_generation(0, 7);
    rec.record_shard_fenced(0);
    assert_eq!(
        METRIC_REPLICATION_LAG_SECONDS,
        "harvest.replication.lag_seconds"
    );
    assert_eq!(
        METRIC_REPLICATION_LAG_BYTES,
        "harvest.replication.lag_bytes"
    );
    assert_eq!(METRIC_REPLICATION_STANDBYS, "harvest.replication.standbys");
    assert_eq!(
        METRIC_REPLICATION_RPO_KNOWN,
        "harvest.replication.rpo_known"
    );
    assert_eq!(METRIC_SHARD_GENERATION, "harvest.shard.generation");
    assert_eq!(METRIC_SHARD_FENCED, "harvest.shard.fenced");
}

#[test]
fn by_id_indeterminate_fanout_observability_has_default_noop_impls_and_stable_names() {
    // Issue #1307: the outbox sweeps could not previously distinguish
    // "retrying, will resolve" from "stuck since Tuesday" except by
    // grepping the `by-id target resolution inconclusive` warning.
    let rec = NoOpMetrics;
    rec.record_external_cancel_sent("delivered", None);
    rec.record_external_cancel_sent("failed", Some("target_unknown"));
    rec.record_external_by_id_indeterminate_shard(0, "no_pool");
    rec.record_external_signal_by_id_oldest_pending_indeterminate_age(0.0);
    rec.record_external_cancel_by_id_oldest_pending_indeterminate_age(30.5);
    rec.record_external_by_id_found_over_incomplete_fanout(2);
    rec.record_external_by_id_other_live_observed(1);
    assert_eq!(
        METRIC_EXTERNAL_CANCEL_SENT,
        "harvest.workflow.external_cancel.sent"
    );
    assert_eq!(
        METRIC_EXTERNAL_BY_ID_INDETERMINATE_SHARD,
        "harvest.external_signal.by_id_indeterminate_shard"
    );
    assert_eq!(
        METRIC_EXTERNAL_SIGNAL_BY_ID_OLDEST_PENDING_AGE,
        "harvest.external_signal.by_id_oldest_pending_indeterminate_age"
    );
    assert_eq!(
        METRIC_EXTERNAL_CANCEL_BY_ID_OLDEST_PENDING_AGE,
        "harvest.external_cancel.by_id_oldest_pending_indeterminate_age"
    );
    assert_eq!(
        METRIC_EXTERNAL_BY_ID_FOUND_OVER_INCOMPLETE_FANOUT,
        "harvest.external_signal.by_id_found_over_incomplete_fanout"
    );
    assert_eq!(
        METRIC_EXTERNAL_BY_ID_OTHER_LIVE_OBSERVED,
        "harvest.external_signal.by_id_other_live_observed"
    );
}

#[test]
fn shard_dispatched_counter_has_default_noop_impl() {
    // AC5 (issue #961): the shard-dimension twin of the #515
    // `harvest.queue.dispatched{queue}`. An operator confirms the live
    // dispatch split ACROSS shards with it. It proves that a deep backlog
    // on a sibling starves no assigned shard.
    let rec = NoOpMetrics;
    rec.record_shard_dispatched(0);
    rec.record_shard_dispatched(2);
    assert_eq!(METRIC_SHARD_DISPATCHED, "harvest.shard.dispatched");
}

#[test]
fn worker_slots_gauge_has_default_noop_impl() {
    // record_worker_slots must exist on MetricsRecorder with
    // (slot_type: SlotType, in_use: u64, available: u64). The constants are
    // the registered names; this verifies shape + no-op (issue #531).
    let rec = NoOpMetrics;
    rec.record_worker_slots(SlotType::Workflow, 0, 0);
    rec.record_worker_slots(SlotType::Activity, 3, 5);
    assert_eq!(METRIC_WORKER_SLOTS_IN_USE, "harvest.worker.slots_in_use");
    assert_eq!(
        METRIC_WORKER_SLOTS_AVAILABLE,
        "harvest.worker.slots_available"
    );
    assert_eq!(METRIC_LABEL_SLOT_TYPE, "slot_type");
}

#[test]
fn slot_type_stringify_is_bounded() {
    assert_eq!(SlotType::Workflow.as_str(), "workflow");
    assert_eq!(SlotType::Activity.as_str(), "activity");
}

#[test]
fn slot_target_gauge_and_tuner_decision_counter_have_default_noop_impls() {
    // record_worker_slot_target / record_tuner_decision must exist on
    // MetricsRecorder with a no-op default (issue #548).
    let rec = NoOpMetrics;
    rec.record_worker_slot_target(SlotType::Workflow, 20);
    rec.record_worker_slot_target(SlotType::Activity, 40);
    rec.record_tuner_decision(SlotType::Workflow, TunerDecision::Grow);
    rec.record_tuner_decision(SlotType::Activity, TunerDecision::Shrink);
    assert_eq!(METRIC_WORKER_SLOT_TARGET, "harvest.worker.slot_target");
    assert_eq!(
        METRIC_WORKER_TUNER_DECISIONS,
        "harvest.worker.tuner_decisions"
    );
    assert_eq!(METRIC_LABEL_DECISION, "decision");
}

#[test]
fn tuner_decision_stringify_is_bounded() {
    assert_eq!(TunerDecision::Grow.as_str(), "grow");
    assert_eq!(TunerDecision::Shrink.as_str(), "shrink");
    assert_eq!(TunerDecision::Hold.as_str(), "hold");
}

// -----------------------------------------------------------------------
// Activity-type pause/resume counter (issue #807)
// -----------------------------------------------------------------------

#[test]
fn activity_pause_actions_counter_has_correct_name_and_labels() {
    // OTel semantic naming: instrument.noun (dot-separated). Deliberately
    // NOT `harvest.activity.paused`. `harvest.queue.paused` is a gauge
    // (#619) and `harvest.workflow.paused` is a counter (#383). A third
    // reuse of that noun would be ambiguous about instrument type.
    assert_eq!(
        METRIC_ACTIVITY_PAUSE_ACTIONS,
        "harvest.activity.pause_actions"
    );
    assert_eq!(METRIC_LABEL_ACTION, "action");
    // The plain `activity` label, not the dotted circuit-breaker variant.
    assert_eq!(METRIC_LABEL_ACTIVITY, "activity");
}

#[test]
fn activity_pause_action_stringify_is_bounded() {
    assert_eq!(ActivityPauseAction::Pause.as_str(), "pause");
    assert_eq!(ActivityPauseAction::Resume.as_str(), "resume");
}

#[test]
fn activity_pause_action_counter_has_a_default_noop_impl() {
    // record_activity_pause_action must exist on MetricsRecorder with a
    // no-op default so adding it is not a breaking change for existing
    // implementers (issue #807).
    let rec = NoOpMetrics;
    rec.record_activity_pause_action("charge_card", ActivityPauseAction::Pause);
    rec.record_activity_pause_action("charge_card", ActivityPauseAction::Resume);
}

#[test]
fn worker_slot_invariant_holds_at_recorder_call_site() {
    // AC: `available + in_use == configured_max` for each slot type within
    // one sampler interval. A tracking recorder seeded with the configured
    // maxima asserts the invariant for every observed sample (issue #531).
    use std::collections::HashMap;
    use std::sync::Mutex;

    struct InvariantRecorder {
        configured: HashMap<&'static str, u64>,
        samples: Mutex<Vec<(&'static str, u64, u64)>>,
    }

    impl MetricsRecorder for InvariantRecorder {
        fn record_worker_slots(&self, slot_type: SlotType, in_use: u64, available: u64) {
            let max = *self
                .configured
                .get(slot_type.as_str())
                .expect("known slot type");
            assert_eq!(
                in_use + available,
                max,
                "in_use + available must equal configured max for {}",
                slot_type.as_str()
            );
            self.samples
                .lock()
                .unwrap()
                .push((slot_type.as_str(), in_use, available));
        }
    }

    let rec = InvariantRecorder {
        configured: HashMap::from([("workflow", 8), ("activity", 16)]),
        samples: Mutex::new(Vec::new()),
    };
    // Simulate one sampler interval: 3 of 8 workflow slots busy, 10 of 16
    // activity slots busy.
    rec.record_worker_slots(SlotType::Workflow, 3, 5);
    rec.record_worker_slots(SlotType::Activity, 10, 6);
    assert_eq!(rec.samples.lock().unwrap().len(), 2);
}

#[test]
fn all_metric_record_methods_compile_without_execution_id() {
    // ADR-0001 §7: execution.id is span-only and FORBIDDEN as a metric label.
    // This test proves by construction that no record_* method on
    // MetricsRecorder accepts an ExecutionId argument. The API surface
    // enforces the cardinality guard, not only the call sites.
    let rec: Arc<dyn MetricsRecorder> = Arc::new(NoOpMetrics);
    // Each call compiles only with no ExecutionId and no raw UUID param
    // that could smuggle one in.
    rec.record_workflow_started("onboarding", "default");
    rec.record_workflow_completed("onboarding", "default", 1.23, WorkflowStatus::Completed);
    rec.record_workflow_history_size("onboarding", 42);
    rec.record_workflow_continue_as_new("onboarding");
    rec.record_activity_completed("send_email", "default", 0.5, ActivityStatus::Completed);
    rec.record_timer_started(60.0);
    rec.record_queue_depth("default", 7);
    rec.record_dlq_entries(0, 3);
    rec.record_schedule_run("workflow", "daily_digest");
    rec.record_schedule_skipped("workflow", "daily_digest", "paused");
    rec.record_retention_tick(0, 100, 50, 0.02);
    rec.record_retention_deleted("onboarding", 50);
    rec.record_summary_deleted("onboarding", 50);
    rec.record_rate_limit_buckets_deleted("dyn-rate", 12);
    rec.record_terminal_tasks_deleted("COMPLETED", 12);
    rec.record_workflow_non_determinism("onboarding", "v1.0.0");
    rec.record_workflow_nondeterministic_block("onboarding", "default");
    rec.record_workflow_history_bloat("onboarding");
    rec.record_schedule_to_start("default", 1.5);
    rec.record_queue_oldest_pending_age("default", 30.0);
    rec.record_worker_slots(SlotType::Workflow, 3, 5);
    // A method that silently accepted execution.id shows up here.
}

#[test]
fn workflow_status_and_activity_status_stringify() {
    assert_eq!(WorkflowStatus::Completed.as_str(), "completed");
    assert_eq!(WorkflowStatus::Failed.as_str(), "failed");
    assert_eq!(WorkflowStatus::Suspended.as_str(), "suspended");
    assert_eq!(WorkflowStatus::ContinuedAsNew.as_str(), "continued_as_new");
    assert_eq!(ActivityStatus::Completed.as_str(), "completed");
    assert_eq!(ActivityStatus::Failed.as_str(), "failed");
}

#[test]
fn webhook_outcome_stringifies_to_bounded_values() {
    assert_eq!(WebhookOutcome::Accepted.as_str(), "accepted");
    assert_eq!(
        WebhookOutcome::IdempotentReplay.as_str(),
        "idempotent_replay"
    );
    assert_eq!(WebhookOutcome::VerifyFailed.as_str(), "verify_failed");
    assert_eq!(WebhookOutcome::ParseFailed.as_str(), "parse_failed");
    assert_eq!(
        WebhookOutcome::MissingIdempotency.as_str(),
        "missing_idempotency"
    );
    assert_eq!(WebhookOutcome::InternalError.as_str(), "internal_error");
    assert_eq!(WebhookOutcome::Accepted.to_string(), "accepted");
}

#[test]
fn noop_metrics_implements_webhook_methods_without_panicking() {
    let rec = NoOpMetrics;
    rec.record_webhook_received("/hooks/orders", WebhookOutcome::Accepted);
    rec.record_webhook_rejected("/hooks/orders", WebhookOutcome::VerifyFailed);
}

#[test]
fn connector_metric_names_are_stable() {
    // These names are the operator-facing contract (dashboards, alerts).
    assert_eq!(METRIC_CONNECTOR_RECEIVED, "harvest.connector.received");
    assert_eq!(METRIC_CONNECTOR_DISPATCHED, "harvest.connector.dispatched");
    assert_eq!(METRIC_CONNECTOR_POISONED, "harvest.connector.poisoned");
    assert_eq!(METRIC_CONNECTOR_LAG, "harvest.connector.lag");
    assert_eq!(METRIC_LABEL_SOURCE, "source");
}

#[test]
fn connector_outcome_stringifies_to_bounded_values() {
    assert_eq!(ConnectorOutcome::Dispatched.as_str(), "dispatched");
    assert_eq!(
        ConnectorOutcome::IdempotentReplay.as_str(),
        "idempotent_replay"
    );
    assert_eq!(ConnectorOutcome::Deferred.as_str(), "deferred");
    assert_eq!(ConnectorOutcome::DeadLettered.as_str(), "dead_lettered");
    assert_eq!(ConnectorOutcome::Retried.as_str(), "retried");
    assert_eq!(ConnectorOutcome::Dispatched.to_string(), "dispatched");
}

#[test]
fn poison_reason_stringifies_to_bounded_values() {
    assert_eq!(PoisonReason::Malformed.as_str(), "malformed");
    assert_eq!(PoisonReason::MappingRejected.as_str(), "mapping_rejected");
    assert_eq!(PoisonReason::TargetRejected.as_str(), "target_rejected");
    assert_eq!(PoisonReason::Malformed.to_string(), "malformed");
}

#[test]
fn connector_outcome_label_values_are_a_small_closed_set() {
    // ADR-0001 §7: the `outcome`/`reason` label values must be a bounded,
    // closed set so `harvest.connector.*` cardinality stays
    // `sources x small-constant`, never `sources x messages`.
    let outcomes = [
        ConnectorOutcome::Dispatched,
        ConnectorOutcome::IdempotentReplay,
        ConnectorOutcome::Deferred,
        ConnectorOutcome::DeadLettered,
        ConnectorOutcome::Retried,
    ];
    let distinct: std::collections::BTreeSet<&str> = outcomes.iter().map(|o| o.as_str()).collect();
    assert_eq!(
        distinct.len(),
        outcomes.len(),
        "outcome labels must be unique"
    );

    let reasons = [
        PoisonReason::Malformed,
        PoisonReason::MappingRejected,
        PoisonReason::TargetRejected,
    ];
    let distinct_reasons: std::collections::BTreeSet<&str> =
        reasons.iter().map(|r| r.as_str()).collect();
    assert_eq!(distinct_reasons.len(), reasons.len());
}

#[test]
fn noop_metrics_implements_connector_methods_without_panicking() {
    let rec = NoOpMetrics;
    rec.record_connector_received("orders");
    rec.record_connector_dispatched("orders", ConnectorOutcome::Dispatched);
    rec.record_connector_poisoned("orders", PoisonReason::Malformed);
    rec.record_connector_lag("orders", 42);
}

#[test]
fn session_acquisition_outcome_stringifies_to_bounded_values() {
    assert_eq!(SessionAcquisitionOutcome::Acquired.as_str(), "acquired");
    assert_eq!(SessionAcquisitionOutcome::TimedOut.as_str(), "timed_out");
    assert_eq!(SessionAcquisitionOutcome::Broken.as_str(), "broken");
    assert_eq!(SessionAcquisitionOutcome::Acquired.to_string(), "acquired");
}

#[test]
fn metric_session_acquisition_name_is_stable() {
    assert_eq!(METRIC_SESSION_ACQUISITION, "harvest.session.acquisition");
}

#[test]
fn noop_metrics_implements_session_acquisition_without_panicking() {
    let rec = NoOpMetrics;
    rec.record_session_acquisition("gpu-workers", SessionAcquisitionOutcome::Acquired);
    rec.record_session_acquisition("gpu-workers", SessionAcquisitionOutcome::TimedOut);
    rec.record_session_acquisition("gpu-workers", SessionAcquisitionOutcome::Broken);
}

#[test]
fn noop_metrics_implements_admission_bypassed_without_panicking() {
    // issue #618: the new bypass counter has a no-op default (additive).
    let rec = NoOpMetrics;
    rec.record_admission_bypassed("outbox");
    rec.record_admission_bypassed("api");
}

#[test]
fn metric_workflow_history_bloat_name_is_stable() {
    assert_eq!(
        METRIC_WORKFLOW_HISTORY_BLOAT,
        "harvest.workflow.history_bloat"
    );
}

#[test]
fn noop_metrics_implements_history_bloat_without_panicking() {
    // issue #704: the new early-warning counter has a no-op default
    // (additive) so a `MetricsRecorder` implementor that predates this
    // issue keeps compiling unchanged.
    let rec = NoOpMetrics;
    rec.record_workflow_history_bloat("onboarding");
}

#[test]
fn default_telemetry_uses_noop_implementations() {
    let telemetry = TelemetryConfig::default();
    assert_eq!(&*telemetry.service_name, "autumn-harvest");
    assert!(telemetry.capture_trace_context().is_none());
    // Calls should not panic; `_guard` keeps the guard alive to the end of
    // the test.
    let _guard = telemetry.install_trace_context(&TraceContextCarrier::default());
    // Metric calls are no-ops.
    telemetry.metrics.record_workflow_started("demo", "default");
    telemetry
        .metrics
        .record_workflow_completed("demo", "default", 0.01, WorkflowStatus::Completed);
    telemetry.metrics.record_workflow_history_size("demo", 2);
    telemetry.metrics.record_workflow_continue_as_new("demo");
    telemetry.metrics.record_activity_completed(
        "send_email",
        "default",
        0.5,
        ActivityStatus::Completed,
    );
    telemetry.metrics.record_timer_started(5.0);
    telemetry.metrics.record_queue_depth("default", 0);
}

#[test]
fn queue_latency_metrics_have_noop_defaults() {
    let rec = NoOpMetrics;
    // Both new queue latency methods must compile with only queue_name and
    // the value (no execution.id) and must not panic on the no-op recorder.
    rec.record_schedule_to_start("default", 0.0);
    rec.record_schedule_to_start("priority", 1.234);
    rec.record_queue_oldest_pending_age("default", 0.0);
    rec.record_queue_oldest_pending_age("priority", 42.5);
}

#[test]
fn builder_overrides_defaults() {
    #[derive(Default)]
    struct CountingPropagator {
        captured: std::sync::atomic::AtomicUsize,
    }

    impl TraceContextPropagator for CountingPropagator {
        fn capture(&self) -> Option<TraceContextCarrier> {
            self.captured
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Some(TraceContextCarrier::from_traceparent("00-aaaa-bbbb-01"))
        }
        fn install(&self, _carrier: &TraceContextCarrier) -> Box<dyn Any + Send> {
            Box::new(())
        }
    }

    let prop = Arc::new(CountingPropagator::default());
    let telemetry = TelemetryConfig::builder()
        .service_name("billing")
        .propagator(prop.clone())
        .build();

    assert_eq!(&*telemetry.service_name, "billing");
    let carrier = telemetry.capture_trace_context().expect("captures carrier");
    assert_eq!(carrier.traceparent.as_deref(), Some("00-aaaa-bbbb-01"));
    assert_eq!(prop.captured.load(std::sync::atomic::Ordering::SeqCst), 1);
}

#[test]
fn metrics_recorder_trait_is_object_safe() {
    #[derive(Default)]
    struct Count {
        workflows: std::sync::atomic::AtomicUsize,
        activities: std::sync::atomic::AtomicUsize,
    }

    impl MetricsRecorder for Count {
        fn record_workflow_completed(&self, _: &str, _: &str, _: f64, _: WorkflowStatus) {
            self.workflows
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
        fn record_activity_completed(&self, _: &str, _: &str, _: f64, _: ActivityStatus) {
            self.activities
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
    }

    let count = Arc::new(Count::default());
    let telemetry = TelemetryConfig::builder().metrics(count.clone()).build();

    telemetry
        .metrics
        .record_workflow_completed("w", "default", 1.0, WorkflowStatus::Completed);
    telemetry
        .metrics
        .record_activity_completed("a", "default", 0.5, ActivityStatus::Completed);

    assert_eq!(count.workflows.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert_eq!(
        count.activities.load(std::sync::atomic::Ordering::SeqCst),
        1
    );
}

// ── Custom metrics tests (issue #532) ────────────────────────────────

#[test]
fn user_metric_prefix_constant_is_correct() {
    assert_eq!(USER_METRIC_PREFIX, "harvest.user.");
}

#[test]
fn validate_user_metric_accepts_valid_name_and_labels() {
    assert!(
        validate_user_metric("orders_processed", &[("tier", "gold")]).is_ok(),
        "valid name + label should pass"
    );
    assert!(
        validate_user_metric("orders_processed", &[]).is_ok(),
        "empty label list should pass"
    );
}

#[test]
fn validate_user_metric_rejects_empty_name() {
    assert_eq!(
        validate_user_metric("", &[]),
        Err(UserMetricError::EmptyName)
    );
}

#[test]
fn validate_user_metric_rejects_harvest_prefix() {
    // Names starting with "harvest." would collide with engine metrics.
    assert_eq!(
        validate_user_metric("harvest.workflow.started", &[]),
        Err(UserMetricError::ReservedPrefix)
    );
    assert_eq!(
        validate_user_metric("harvest.user.something", &[]),
        Err(UserMetricError::ReservedPrefix),
        "even the user prefix itself must be rejected in the suffix argument"
    );
}

#[test]
fn validate_user_metric_rejects_name_too_long() {
    let long_name = "a".repeat(MAX_USER_METRIC_NAME_LEN + 1);
    assert_eq!(
        validate_user_metric(&long_name, &[]),
        Err(UserMetricError::NameTooLong)
    );
}

#[test]
fn validate_user_metric_rejects_too_many_labels() {
    let labels: Vec<(&str, &str)> = (0..=MAX_USER_METRIC_LABELS)
        .map(|_| ("tier", "gold"))
        .collect();
    assert_eq!(
        validate_user_metric("orders", &labels),
        Err(UserMetricError::TooManyLabels)
    );
}

#[test]
fn validate_user_metric_rejects_empty_label_key() {
    assert_eq!(
        validate_user_metric("orders", &[("", "value")]),
        Err(UserMetricError::EmptyLabelKey)
    );
}

#[test]
fn validate_user_metric_rejects_forbidden_label_keys() {
    // ADR-0001 §7 cardinality rule: these keys are never allowed on metrics.
    for forbidden in FORBIDDEN_USER_LABEL_KEYS {
        let result = validate_user_metric("orders", &[(forbidden, "some-uuid")]);
        assert!(
            matches!(result, Err(UserMetricError::ForbiddenLabelKey(_))),
            "label key \"{forbidden}\" should be forbidden"
        );
    }
}

#[test]
fn user_metrics_noop_recorder_is_suppressed_silently() {
    // With NoOpMetrics the is_enabled() gate returns false so no validation
    // is run and nothing panics, even for a theoretically invalid name.
    let rec = NoOpMetrics;
    let m = UserMetrics::new(&rec, false);
    m.counter("orders", 1, &[]);
    m.gauge("queue_depth", 3.0, &[]);
    m.histogram("latency_ms", 42.0, &[]);
}

#[test]
fn user_metrics_suppressed_flag_short_circuits_even_with_real_recorder() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[derive(Default)]
    struct CountingRec(AtomicUsize);
    impl MetricsRecorder for CountingRec {
        fn is_enabled(&self) -> bool {
            true
        }
        fn record_user_counter(&self, _name: &str, _val: u64, _labels: &[(&str, &str)]) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    let rec = CountingRec::default();
    let m = UserMetrics::new(&rec, true); // suppressed = true (replay mode)
    m.counter("orders", 1, &[]);
    m.counter("orders", 1, &[]);
    assert_eq!(
        rec.0.load(Ordering::SeqCst),
        0,
        "suppressed handle must emit zero samples"
    );
}

#[test]
fn user_metrics_live_handle_emits_to_recorder() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[derive(Default)]
    struct CountingRec(AtomicUsize);
    impl MetricsRecorder for CountingRec {
        fn is_enabled(&self) -> bool {
            true
        }
        fn record_user_counter(&self, name: &str, val: u64, _labels: &[(&str, &str)]) {
            assert!(
                name.starts_with(USER_METRIC_PREFIX),
                "emitted name must start with USER_METRIC_PREFIX"
            );
            self.0
                .fetch_add(usize::try_from(val).unwrap_or(usize::MAX), Ordering::SeqCst);
        }
    }

    let rec = CountingRec::default();
    let m = UserMetrics::new(&rec, false); // not suppressed
    m.counter("orders_processed", 3, &[("tier", "gold")]);
    assert_eq!(rec.0.load(Ordering::SeqCst), 3);
}

#[test]
fn user_metrics_drops_call_with_forbidden_label_key() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[derive(Default)]
    struct CountingRec(AtomicUsize);
    impl MetricsRecorder for CountingRec {
        fn is_enabled(&self) -> bool {
            true
        }
        fn record_user_counter(&self, _name: &str, _val: u64, _labels: &[(&str, &str)]) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    let rec = CountingRec::default();
    let m = UserMetrics::new(&rec, false);
    // execution.id is forbidden — call should be dropped (warn + return)
    m.counter("orders", 1, &[("execution.id", "some-uuid")]);
    assert_eq!(
        rec.0.load(Ordering::SeqCst),
        0,
        "metric with forbidden label must be dropped"
    );
}

#[test]
fn record_user_counter_has_noop_default() {
    // Verify the three new default methods compile and are no-ops on NoOpMetrics.
    let rec = NoOpMetrics;
    rec.record_user_counter("harvest.user.orders", 1, &[("tier", "gold")]);
    rec.record_user_gauge("harvest.user.balance", 42.0, &[]);
    rec.record_user_histogram("harvest.user.latency_ms", 10.5, &[]);
}

#[test]
fn execution_id_is_not_a_parameter_of_record_user_counter() {
    // ADR-0001 §7 — execution.id must not appear in the method signature.
    // This test verifies it by construction: the call below compiles only
    // because the signature is (name, value, labels) with no exec-id param.
    let rec: Arc<dyn MetricsRecorder> = Arc::new(NoOpMetrics);
    rec.record_user_counter("harvest.user.orders", 1, &[("tier", "gold")]);
}

// -----------------------------------------------------------------------
// Saga compensation observability (issue #801)
// -----------------------------------------------------------------------

#[test]
fn saga_metric_constants_are_stable() {
    // ADR-0001 §7 naming convention (instrument.noun) specifies the saga
    // compensation counters. Alert-pack PromQL depends on the rendered
    // Prometheus names, so the constants must never drift.
    assert_eq!(METRIC_SAGA_COMPENSATED, "harvest.saga.compensated");
    assert_eq!(
        METRIC_SAGA_COMPENSATION_FAILED,
        "harvest.saga.compensation_failed"
    );
}

#[test]
fn workflow_active_metric_and_label_constant_names() {
    // Issue #770 — the gauge name and the `state` label constant.
    assert_eq!(METRIC_WORKFLOW_ACTIVE, "harvest.workflow.active");
    assert_eq!(METRIC_LABEL_STATE, "state");
}

#[test]
fn record_workflow_active_has_noop_default() {
    // MetricsRecorder::record_workflow_active must exist with a no-op
    // default body (`state` as `&str`) so existing MetricsRecorder impls
    // compile unchanged. Must not panic.
    let rec = NoOpMetrics;
    rec.record_workflow_active("checkout", "running", 3);
    rec.record_workflow_active("checkout", "paused", 0);
}

#[test]
fn record_saga_compensated_has_noop_default() {
    // MetricsRecorder::record_saga_compensated must exist with a no-op
    // default body so existing MetricsRecorder implementations compile
    // without changes (AC4).
    let rec = NoOpMetrics;
    rec.record_saga_compensated("book_trip", "default");
}

#[test]
fn record_saga_compensation_failed_has_noop_default() {
    // Same additive no-op-default contract for the dangling-state counter.
    let rec = NoOpMetrics;
    rec.record_saga_compensation_failed("book_trip", "default");
}

#[test]
fn execution_id_is_not_a_parameter_of_record_saga_counters() {
    // Compile-level pin ONLY: this test proves that the two methods exist
    // and accept exactly (workflow_name, queue). The trait signature is the
    // cardinality guarantee, because an ExecutionId parameter would not
    // compile. It asserts nothing at runtime and is not evidence of
    // production label content. The context-level label tests and the
    // metrics_rs_adapter bridge test pin that.
    let rec: Arc<dyn MetricsRecorder> = Arc::new(NoOpMetrics);
    rec.record_saga_compensated("billing", "default");
    rec.record_saga_compensation_failed("billing", "default");
}

// -----------------------------------------------------------------------
// Capability-miss release / escalate counter (issue #804)
// -----------------------------------------------------------------------

#[test]
fn metric_capability_miss_constant_has_correct_name() {
    // AC5 names the counter `harvest.task.capability_miss`. It shares the
    // `harvest.task.*` family with `harvest.task.quarantined` (issue #367)
    // so the two fleet-health task signals sort together on a dashboard.
    assert_eq!(METRIC_TASK_CAPABILITY_MISS, "harvest.task.capability_miss");
}

#[test]
fn metric_label_task_type_has_correct_name() {
    assert_eq!(METRIC_LABEL_TASK_TYPE, "task_type");
}

#[test]
fn record_task_capability_miss_has_noop_default() {
    // Additive no-op default so every existing MetricsRecorder impl
    // compiles unchanged (the established recipe: #519, #367, #618).
    let rec = NoOpMetrics;
    rec.record_task_capability_miss("default", "workflow", "released");
    rec.record_task_capability_miss("default", "activity", "escalated");
}

#[test]
fn capability_miss_outcome_labels_are_bounded() {
    // AC5 requires that operators can "alert on the escalation" — that is
    // only expressible if release and escalation are DISTINGUISHABLE on the
    // counter. The issue text names `{queue, task_type}`. The counter ships
    // a deliberate bounded SUPERSET with `outcome`, matching the repo idiom
    // (`harvest.schedule.fire_attempts{outcome}`,
    // `harvest.workflow.terminal{outcome}`).
    //
    // Exactly three values, all compile-time constants — no caller-supplied
    // string can widen the cardinality.
    assert_eq!(CAPABILITY_MISS_OUTCOME_RELEASED, "released");
    assert_eq!(CAPABILITY_MISS_OUTCOME_ESCALATED, "escalated");
    assert_eq!(
        CAPABILITY_MISS_OUTCOME_ESCALATED_NEVER_OFFERED,
        "escalated_never_offered"
    );

    let all = [
        CAPABILITY_MISS_OUTCOME_RELEASED,
        CAPABILITY_MISS_OUTCOME_ESCALATED,
        CAPABILITY_MISS_OUTCOME_ESCALATED_NEVER_OFFERED,
    ];
    let distinct: std::collections::BTreeSet<&str> = all.iter().copied().collect();
    assert_eq!(distinct.len(), all.len(), "outcome values must be distinct");

    // PromQL `=` is exact string equality, so the paging rule's
    // `outcome="escalated"` selector excludes the never-offered value ONLY
    // while that value is not itself `escalated`. Pin the non-prefix
    // relationship the alert pack depends on: a future rename to something
    // like `escalated` + a suffix matcher would silently re-conflate them.
    assert_ne!(
        CAPABILITY_MISS_OUTCOME_ESCALATED,
        CAPABILITY_MISS_OUTCOME_ESCALATED_NEVER_OFFERED
    );
}

#[test]
fn execution_id_is_not_a_parameter_of_record_task_capability_miss() {
    // Compile-level cardinality pin (ADR-0001 §7): the signature accepts
    // exactly three bounded strings. An ExecutionId parameter would not
    // compile, so unbounded per-execution series are impossible here by
    // construction.
    let rec: Arc<dyn MetricsRecorder> = Arc::new(NoOpMetrics);
    rec.record_task_capability_miss("default", "workflow", "released");
}

// ── Bounded build_id label (issue #1814) ────────────────────────────

#[test]
fn build_id_label_cap_admits_up_to_max_then_buckets() {
    let cap = BuildIdLabelCap::new(2);
    assert_eq!(cap.label("a"), "a");
    assert_eq!(cap.label("b"), "b");
    assert_eq!(cap.label("c"), BUILD_ID_LABEL_OTHER, "over the cap");
    assert_eq!(cap.label("a"), "a", "an admitted build stays admitted");
    assert_eq!(cap.label("b"), "b");
}

#[test]
fn build_id_label_cap_maps_empty_to_none_and_long_to_other() {
    let cap = BuildIdLabelCap::new(4);
    assert_eq!(cap.label(""), BUILD_ID_LABEL_NONE);
    let long = "x".repeat(MAX_BUILD_ID_LABEL_LEN + 1);
    assert_eq!(cap.label(&long), BUILD_ID_LABEL_OTHER);
    let edge = "y".repeat(MAX_BUILD_ID_LABEL_LEN);
    assert_eq!(
        cap.label(&edge),
        edge.as_str(),
        "the length bound is inclusive"
    );
    // Neither sentinel uses an admission slot.
    for build in ["p", "q", "r"] {
        assert_eq!(cap.label(build), build);
    }
}

#[test]
fn the_label_encoding_is_one_to_one_and_keeps_sentinels_apart() {
    let cap = BuildIdLabelCap::new(16);
    assert_eq!(cap.label(BUILD_ID_LABEL_NONE), "build:none");
    assert_eq!(cap.label(BUILD_ID_LABEL_OTHER), "build:__other__");
    assert_eq!(cap.label("build:none"), "build:build:none");
    assert_eq!(cap.label("build:x"), "build:build:x");
    assert_eq!(cap.label("v1"), "v1");
    // Distinct real ids give distinct labels, none of them a sentinel.
    let ids = [
        "none",
        "build:none",
        "build:build:none",
        "__other__",
        "build:__other__",
        "v1",
    ];
    let labels: std::collections::HashSet<String> =
        ids.iter().map(|id| cap.label(id).into_owned()).collect();
    assert_eq!(labels.len(), ids.len());
    assert!(!labels.contains(BUILD_ID_LABEL_NONE));
    assert!(!labels.contains(BUILD_ID_LABEL_OTHER));
    // The sentinels still mean "no build" and "over the cap" only.
    assert_eq!(cap.label(""), BUILD_ID_LABEL_NONE);
}

#[test]
fn an_escaped_label_over_the_length_bound_is_bucketed() {
    let cap = BuildIdLabelCap::new(4);
    let id = format!("build:{}", "y".repeat(MAX_BUILD_ID_LABEL_LEN - 6));
    assert_eq!(id.len(), MAX_BUILD_ID_LABEL_LEN);
    assert_eq!(
        cap.label(&id),
        BUILD_ID_LABEL_OTHER,
        "the prefix pushes it over"
    );
}

#[test]
fn build_id_label_cap_of_zero_buckets_every_build() {
    let cap = BuildIdLabelCap::new(0);
    assert_eq!(cap.label("v1"), BUILD_ID_LABEL_OTHER);
    assert_eq!(cap.label(""), BUILD_ID_LABEL_NONE);
}

#[test]
fn global_build_id_label_applies_the_sentinel_rules() {
    // This test admits no build, so it cannot fill the process-wide cap
    // that other tests in this binary share.
    assert_eq!(build_id_label(""), BUILD_ID_LABEL_NONE);
    let long = "z".repeat(MAX_BUILD_ID_LABEL_LEN + 1);
    assert_eq!(build_id_label(&long), BUILD_ID_LABEL_OTHER);
}

#[test]
fn build_labelled_defaults_forward_to_the_unlabelled_methods() {
    #[derive(Default)]
    struct Rec(std::sync::Mutex<Vec<&'static str>>);
    impl MetricsRecorder for Rec {
        fn record_workflow_terminal(&self, _: &str, _: &str, _: WorkflowStatus) {
            self.0.lock().unwrap().push("terminal");
        }
        fn record_workflow_completed(&self, _: &str, _: &str, _: f64, _: WorkflowStatus) {
            self.0.lock().unwrap().push("wf_duration");
        }
        fn record_workflow_nondeterministic_block(&self, _: &str, _: &str) {
            self.0.lock().unwrap().push("nd_block");
        }
        fn record_activity_attempt(&self, _: &str, _: &str, _: ActivityStatus) {
            self.0.lock().unwrap().push("attempt");
        }
        fn record_activity_completed(&self, _: &str, _: &str, _: f64, _: ActivityStatus) {
            self.0.lock().unwrap().push("act_duration");
        }
    }
    let rec = Rec::default();
    rec.record_workflow_terminal_for_build("wf", "q", "b", WorkflowStatus::Failed);
    rec.record_workflow_completed_for_build("wf", "q", "b", 1.0, WorkflowStatus::Completed);
    rec.record_workflow_nondeterministic_block_for_build("wf", "q", "b");
    rec.record_activity_attempt_for_build("a", "q", "b", ActivityStatus::Failed);
    rec.record_activity_completed_for_build("a", "q", "b", 1.0, ActivityStatus::Failed, None);
    rec.record_build_ramp_aborted("q", "failure_rate");
    assert_eq!(
        rec.0.lock().unwrap().as_slice(),
        &[
            "terminal",
            "wf_duration",
            "nd_block",
            "attempt",
            "act_duration"
        ]
    );
}

#[test]
fn emit_workflow_terminal_for_build_skips_canary_and_passes_the_label() {
    #[derive(Default)]
    struct Rec(std::sync::Mutex<Vec<(String, String)>>);
    impl MetricsRecorder for Rec {
        fn record_workflow_terminal_for_build(
            &self,
            wf: &str,
            _: &str,
            build_id: &str,
            _: WorkflowStatus,
        ) {
            self.0
                .lock()
                .unwrap()
                .push((wf.to_owned(), build_id.to_owned()));
        }
    }
    let rec = Rec::default();
    emit_workflow_terminal_for_build(
        &rec,
        "__harvest_canary_probe__default",
        "default",
        "b1",
        WorkflowStatus::Completed,
    );
    emit_workflow_terminal_for_build(
        &rec,
        "orders",
        "default",
        &build_id_label(""),
        WorkflowStatus::Failed,
    );
    assert_eq!(
        rec.0.lock().unwrap().as_slice(),
        &[("orders".to_owned(), BUILD_ID_LABEL_NONE.to_owned())]
    );
}

#[test]
fn metric_build_ramp_aborted_name_is_stable() {
    assert_eq!(METRIC_BUILD_RAMP_ABORTED, "harvest.build.ramp_aborted");
    assert_eq!(BUILD_ID_LABEL_NONE, "none");
    assert_eq!(BUILD_ID_LABEL_OTHER, "__other__");
}

#[test]
fn the_tls_key_exchange_counter_has_a_stable_name_and_a_noop_default() {
    // Issue #2920: dashboards and alerts read these names.
    assert_eq!(METRIC_TLS_KEY_EXCHANGE, "harvest.tls.key_exchange");
    assert_eq!(METRIC_LABEL_CLASS, "class");
    NoOpMetrics.record_tls_key_exchanges(1, 2, 3);
}

#[test]
fn the_agent_reversibility_counters_have_stable_names_and_noop_defaults() {
    // Issue #3009: dashboards and the design record read these names.
    assert_eq!(
        METRIC_AGENT_REVERSIBILITY_CALLS,
        "harvest.agent.reversibility.calls"
    );
    assert_eq!(
        METRIC_AGENT_REVERSIBILITY_WOULD_ASK,
        "harvest.agent.reversibility.would_ask"
    );
    assert_eq!(
        METRIC_AGENT_REVERSIBILITY_WOULD_DENY,
        "harvest.agent.reversibility.would_deny"
    );
    assert_eq!(
        METRIC_AGENT_REVERSIBILITY_EVENTS,
        "harvest.agent.reversibility.events"
    );
    assert_eq!(
        METRIC_AGENT_REVERSIBILITY_UNKNOWN_OUTCOMES,
        "harvest.agent.reversibility.unknown_outcomes"
    );
    assert_eq!(METRIC_LABEL_MODE, "mode");
    assert_eq!(METRIC_LABEL_BASIS, "basis");
    NoOpMetrics.record_agent_reversibility_calls("shadow", "write", "clean", "declared", 1);
    NoOpMetrics.record_agent_reversibility_would_ask("shadow", "write", "residue", 1);
    NoOpMetrics.record_agent_reversibility_would_deny("shadow", "external", "clean", 1);
    NoOpMetrics.record_agent_reversibility_event("shadow", "start", 1);
    NoOpMetrics.record_agent_reversibility_unknown_outcomes("shadow", "timeout", 1);
}

/// The calls of [`emit_activity_attempt`], in order.
#[derive(Default)]
struct AttemptCalls(std::sync::Mutex<Vec<String>>);

impl MetricsRecorder for AttemptCalls {
    fn record_activity_completed_for_build(
        &self,
        activity_name: &str,
        queue: &str,
        build_id: &str,
        _duration_secs: f64,
        status: ActivityStatus,
        error_type: Option<&str>,
    ) {
        self.0.lock().unwrap().push(format!(
            "duration {activity_name} {queue} {build_id} {} {error_type:?}",
            status.as_str()
        ));
    }

    fn record_activity_attempt_for_build(
        &self,
        activity_name: &str,
        queue: &str,
        build_id: &str,
        outcome: ActivityStatus,
    ) {
        self.0.lock().unwrap().push(format!(
            "attempt {activity_name} {queue} {build_id} {}",
            outcome.as_str()
        ));
    }

    fn record_activity_failed(
        &self,
        activity_name: &str,
        workflow_type: &str,
        error_type: &str,
        non_retryable: bool,
    ) {
        self.0.lock().unwrap().push(format!(
            "failed {activity_name} [{workflow_type}] {error_type} {non_retryable}"
        ));
    }
}

#[test]
fn emit_activity_attempt_records_the_failed_counter_only_for_a_failure() {
    let calls = AttemptCalls::default();
    emit_activity_attempt(
        &calls,
        "charge",
        "q",
        "b1",
        0.5,
        ActivityStatus::Completed,
        None,
    );
    emit_activity_attempt(
        &calls,
        "charge",
        "q",
        "b1",
        0.0,
        ActivityStatus::Failed,
        Some(("PayloadDecodeFailed", true)),
    );
    assert_eq!(
        *calls.0.lock().unwrap(),
        [
            "duration charge q b1 completed None",
            "attempt charge q b1 completed",
            "duration charge q b1 failed Some(\"PayloadDecodeFailed\")",
            "attempt charge q b1 failed",
            "failed charge [] PayloadDecodeFailed true",
        ]
    );
}
