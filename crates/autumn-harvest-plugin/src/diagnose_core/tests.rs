//! Unit tests of the backend-neutral diagnose finish.

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use autumn_harvest::awaitables::{Awaitable, AwaitableKind};
use autumn_harvest::payload_codec::{LossyDecodeOutcome, PayloadCodecs};
use autumn_harvest::stall_diagnosis::ExecutionHealth;

use super::WorkflowDiagnoseResponse;
use super::{
    DiagnoseRun, DiagnoseSnapshot, DiagnoseTask, DiagnoseWorkflowTask, Liveness, TaskLiveness,
    WorkflowTaskLiveness, circuit_cooldown_until, contributing_reasons_for,
    decode_surfaced_activity_error, finish, local_circuit_snapshot_is_authoritative,
};
use crate::api::WorkflowAwaitablesResponse;

/// A worker model with one fixed answer for every row.
struct FakeLiveness {
    task: TaskLiveness,
    workflow_task: WorkflowTaskLiveness,
}

impl FakeLiveness {
    /// Every row has a live worker, and the local breaker is the answer.
    const fn live() -> Self {
        Self {
            task: TaskLiveness {
                has_live_worker: true,
                claimant_is_live: None,
                local_breaker_authoritative: true,
                rate_limit_gate_applies: true,
            },
            workflow_task: WorkflowTaskLiveness {
                has_live_worker: true,
                claimant_is_live: None,
            },
        }
    }
}

impl Liveness for FakeLiveness {
    fn activity(&self, _task: &DiagnoseTask, _locally_tracked: bool) -> TaskLiveness {
        self.task
    }

    fn workflow_task(&self, _task: &DiagnoseWorkflowTask) -> WorkflowTaskLiveness {
        self.workflow_task
    }
}

/// A replay result that the test never expects to see.
type ReplayResult = Result<WorkflowAwaitablesResponse, &'static str>;

fn run(state: &str) -> DiagnoseRun {
    DiagnoseRun {
        execution_id: "exec-1".to_string(),
        workflow_id: "wf-1".to_string(),
        workflow_name: "order".to_string(),
        state: state.to_string(),
        error: None,
        completed_at: None,
        pause_actor: None,
        paused_at: None,
        nd_block: None,
    }
}

fn snapshot(state: &str) -> DiagnoseSnapshot {
    let now = jiff::Timestamp::now();
    let mut snapshot = DiagnoseSnapshot::new(run(state), now, Some(now));
    snapshot.now = now;
    snapshot
}

fn pending_task(now: jiff::Timestamp) -> DiagnoseTask {
    DiagnoseTask {
        state: "PENDING".to_string(),
        activity_name: Some("charge".to_string()),
        queue_name: "billing".to_string(),
        attempt: 1,
        error: None,
        scheduled_at: now - jiff::SignedDuration::from_secs(10),
        rate_limit_key: None,
        concurrency_key: None,
        concurrency_cap: None,
        task_type: "activity".to_string(),
        required_build_id: None,
        required_capabilities: None,
        session_id: None,
        sticky_worker_id: None,
        worker_id: None,
        parked: false,
        remote: false,
    }
}

fn replay_report(wait_set: &str, awaitables: Vec<Awaitable>) -> WorkflowAwaitablesResponse {
    WorkflowAwaitablesResponse {
        execution_id: "exec-1".to_string(),
        workflow_id: "wf-1".to_string(),
        workflow_name: "order".to_string(),
        state: "RUNNING".to_string(),
        is_terminal: false,
        wait_set: wait_set.to_string(),
        wait_set_reason: None,
        awaitables,
        truncated: false,
        truncated_kinds: Vec::new(),
        category_cap: autumn_harvest::awaitables::AWAITABLE_CATEGORY_CAP,
    }
}

fn signal_awaitable(name: &str) -> Awaitable {
    Awaitable {
        kind: AwaitableKind::Signal,
        name: Some(name.to_string()),
        id: None,
        since: None,
        deadline: None,
        local: false,
        external: false,
    }
}

/// A replay that must not run: the database facts already decide.
fn unused_replay() -> std::future::Ready<ReplayResult> {
    panic!("the replay ran although the database facts decided the verdict")
}

async fn diagnose<F, Fut>(
    snapshot: DiagnoseSnapshot,
    liveness: &FakeLiveness,
    replay: F,
) -> WorkflowDiagnoseResponse
where
    F: FnOnce() -> Fut + Send,
    Fut: Future<Output = ReplayResult> + Send,
{
    let mut outcome = LossyDecodeOutcome::default();
    finish(
        snapshot,
        liveness,
        replay,
        Duration::from_secs(5),
        None,
        &mut outcome,
    )
    .await
}

fn kind(response: &WorkflowDiagnoseResponse) -> Option<&'static str> {
    response
        .blocked_on
        .as_ref()
        .map(autumn_harvest::stall_diagnosis::BlockedOn::kind)
}

#[tokio::test]
async fn a_failing_replay_degrades_to_history_only() {
    let response = diagnose(snapshot("RUNNING"), &FakeLiveness::live(), || async {
        Err::<WorkflowAwaitablesResponse, _>("replay failed")
    })
    .await;
    assert_eq!(response.wait_set, "history_only");
    assert_eq!(
        response.wait_set_reason.as_deref(),
        Some("wait_set_unavailable")
    );
    assert_eq!(kind(&response), Some("no_pending_work"));
    assert_eq!(response.health, ExecutionHealth::Stalled);
}

#[tokio::test]
async fn a_replay_timeout_gives_wait_set_timed_out() {
    let mut outcome = LossyDecodeOutcome::default();
    let response = finish(
        snapshot("RUNNING"),
        &FakeLiveness::live(),
        std::future::pending::<ReplayResult>,
        Duration::from_millis(20),
        None,
        &mut outcome,
    )
    .await;
    assert_eq!(response.wait_set, "history_only");
    assert_eq!(
        response.wait_set_reason.as_deref(),
        Some("wait_set_timed_out")
    );
    assert_eq!(kind(&response), Some("no_pending_work"));
}

#[tokio::test]
async fn a_replayed_signal_wins_over_no_pending_work() {
    let response = diagnose(snapshot("RUNNING"), &FakeLiveness::live(), || async {
        Ok(replay_report("replayed", vec![signal_awaitable("approve")]))
    })
    .await;
    assert_eq!(response.wait_set, "replayed");
    assert_eq!(response.wait_set_reason, None);
    assert_eq!(kind(&response), Some("awaiting_signal"));
    assert_eq!(response.health, ExecutionHealth::BlockedExternal);
}

#[tokio::test]
async fn a_replay_that_went_terminal_is_history_only() {
    let response = diagnose(snapshot("RUNNING"), &FakeLiveness::live(), || async {
        Ok(replay_report("terminal", Vec::new()))
    })
    .await;
    assert_eq!(response.wait_set, "history_only");
    assert_eq!(
        response.wait_set_reason.as_deref(),
        Some("execution_went_terminal")
    );
}

#[tokio::test]
async fn a_database_verdict_skips_the_replay() {
    let mut snapshot = snapshot("RUNNING");
    snapshot.tasks.push(pending_task(snapshot.now));
    let response = diagnose(snapshot, &FakeLiveness::live(), unused_replay).await;
    assert_eq!(response.wait_set, "not_consulted");
    assert_eq!(kind(&response), Some("healthy_in_progress"));
    assert_eq!(response.contributing_reason_codes, [] as [String; 0]);
}

#[tokio::test]
async fn the_liveness_answer_drives_the_no_worker_verdict() {
    let mut snapshot = snapshot("RUNNING");
    snapshot.tasks.push(pending_task(snapshot.now));
    let mut liveness = FakeLiveness::live();
    liveness.task.has_live_worker = false;
    let response = diagnose(snapshot, &liveness, unused_replay).await;
    assert_eq!(kind(&response), Some("activity_no_worker"));
    assert_eq!(response.contributing_reason_codes, ["no_live_worker"]);
    assert_eq!(response.health, ExecutionHealth::Stalled);
}

fn forced_open_breaker(snapshot: &mut DiagnoseSnapshot) {
    snapshot.breakers.tracked.push("charge".to_string());
    snapshot.breakers.phases.insert(
        "charge".to_string(),
        autumn_harvest::circuit_breaker::CircuitSnapshot {
            activity_name: "charge".to_string(),
            state: "open",
            forced_open: true,
            last_trip: None,
            rolling_failure_count: 0,
            time_until_probe_secs: None,
            failure_threshold: 5,
            window_secs: 30.0,
            cooldown_secs: 60.0,
            open_mode: autumn_harvest::policy::CircuitOpenMode::Defer,
        },
    );
}

#[tokio::test]
async fn a_breaker_counts_only_when_the_liveness_says_it_is_authoritative() {
    let mut authoritative = snapshot("RUNNING");
    authoritative.tasks.push(pending_task(authoritative.now));
    forced_open_breaker(&mut authoritative);
    let mut peer = authoritative.clone();

    let response = diagnose(authoritative, &FakeLiveness::live(), unused_replay).await;
    assert_eq!(kind(&response), Some("activity_circuit_open"));
    assert_eq!(response.contributing_reason_codes, ["circuit_open"]);

    let mut liveness = FakeLiveness::live();
    liveness.task.local_breaker_authoritative = false;
    peer.run.execution_id = "exec-2".to_string();
    let response = diagnose(peer, &liveness, unused_replay).await;
    assert_eq!(kind(&response), Some("healthy_in_progress"));
    assert_eq!(response.contributing_reason_codes, [] as [String; 0]);
}

#[tokio::test]
async fn the_rate_limit_gate_needs_the_liveness_consent() {
    let mut gated = snapshot("RUNNING");
    let mut task = pending_task(gated.now);
    task.rate_limit_key = Some("k".to_string());
    gated.tasks.push(task);
    gated.rate_limit_gate.saturated.insert("k".to_string());
    let ungated = gated.clone();

    let response = diagnose(gated, &FakeLiveness::live(), unused_replay).await;
    assert_eq!(kind(&response), Some("activity_rate_limited"));
    assert_eq!(response.contributing_reason_codes, ["rate_limit_exhausted"]);

    let mut liveness = FakeLiveness::live();
    liveness.task.rate_limit_gate_applies = false;
    let response = diagnose(ungated, &liveness, unused_replay).await;
    assert_eq!(kind(&response), Some("healthy_in_progress"));
}

#[tokio::test]
async fn a_saturated_concurrency_key_defers_the_row() {
    let mut snapshot = snapshot("RUNNING");
    let mut task = pending_task(snapshot.now);
    task.concurrency_key = Some("tenant-a".to_string());
    task.concurrency_cap = Some(2);
    snapshot.tasks.push(task);
    snapshot
        .running_by_key
        .insert(("tenant-a".to_string(), "activity".to_string()), 2);
    let response = diagnose(snapshot, &FakeLiveness::live(), unused_replay).await;
    assert_eq!(kind(&response), Some("activity_concurrency_deferred"));
}

#[tokio::test]
async fn the_workflow_task_liveness_feeds_the_workflow_task_facts() {
    let mut snapshot = snapshot("RUNNING");
    snapshot.workflow_task = Some(DiagnoseWorkflowTask {
        state: "PENDING".to_string(),
        worker_id: None,
        queue_name: "decisions".to_string(),
        scheduled_at: snapshot.now - jiff::SignedDuration::from_secs(10),
        required_build_id: None,
        required_capabilities: None,
        session_id: None,
        sticky_worker_id: None,
        created_at: None,
        timer_fires_at: None,
        held_by_queue_pause: true,
    });
    let mut liveness = FakeLiveness::live();
    liveness.workflow_task.has_live_worker = false;
    let response = diagnose(snapshot, &liveness, unused_replay).await;
    assert_eq!(kind(&response), Some("workflow_no_worker"));
}

#[tokio::test]
async fn a_paused_run_reports_its_actor() {
    let mut snapshot = snapshot("PAUSED");
    snapshot.run.pause_actor = Some("ops".to_string());
    snapshot.run.paused_at = Some(snapshot.now);
    let response = diagnose(snapshot, &FakeLiveness::live(), unused_replay).await;
    assert_eq!(kind(&response), Some("paused"));
    assert_eq!(response.wait_set, "not_consulted");
}

#[tokio::test]
async fn the_event_age_is_measured_from_the_report_start() {
    let mut snapshot = snapshot("RUNNING");
    snapshot.tasks.push(pending_task(snapshot.now));
    snapshot.last_event_at = Some(snapshot.report_started_at - jiff::SignedDuration::from_secs(90));
    let response = diagnose(snapshot, &FakeLiveness::live(), unused_replay).await;
    let age = response.last_event_age_seconds.unwrap_or_default();
    assert!((age - 90.0).abs() < 0.001, "age was {age}");
}

/// A codec that reverses the bytes, so an envelope round-trips.
struct ReverseCodec;

impl autumn_harvest::payload_codec::PayloadCodec for ReverseCodec {
    fn codec_id(&self) -> &'static str {
        "reverse"
    }
    fn encode(&self, raw: &[u8]) -> Result<Vec<u8>, autumn_harvest::payload_codec::CodecError> {
        let mut v = raw.to_vec();
        v.reverse();
        Ok(v)
    }
    fn decode(&self, encoded: &[u8]) -> Result<Vec<u8>, autumn_harvest::payload_codec::CodecError> {
        let mut v = encoded.to_vec();
        v.reverse();
        Ok(v)
    }
}

fn reversing_codecs() -> PayloadCodecs {
    let mut codecs = PayloadCodecs::default();
    codecs.set_default(Arc::new(ReverseCodec));
    codecs
}

/// Wrap `plaintext` the way a codec-encrypting deployment stores an
/// encoded TEXT error: the serialized form of a codec envelope around a
/// JSON string. Built through the public `encode_event` seam (encoding a
/// string-valued payload field) so the fixture can never drift from the
/// engine's real envelope shape.
fn encoded_error_envelope(plaintext: &str) -> String {
    let codecs = reversing_codecs();
    let event = autumn_harvest::WorkflowEvent::WorkflowCompleted {
        output: serde_json::Value::String(plaintext.to_string()),
    };
    let event_data = codecs.encode_event(&event).expect("encode event");
    let envelope = &event_data["data"]["output"];
    assert_eq!(
        envelope["_harvest_codec_envelope"], 1,
        "fixture sanity: the encoded field must carry a codec envelope"
    );
    serde_json::to_string(envelope).expect("serialize envelope")
}

#[tokio::test]
async fn a_terminal_run_decodes_its_error_and_reads_no_facts() {
    let mut snapshot = snapshot("FAILED");
    snapshot.run.error = Some(encoded_error_envelope("card declined"));
    snapshot.run.completed_at = Some(snapshot.now);
    let codecs = reversing_codecs();
    let mut outcome = LossyDecodeOutcome::default();
    let response = finish(
        snapshot,
        &FakeLiveness::live(),
        unused_replay,
        Duration::from_secs(5),
        Some(&codecs),
        &mut outcome,
    )
    .await;
    assert_eq!(response.health, ExecutionHealth::Terminal);
    assert!(response.blocked_on.is_none());
    assert_eq!(response.wait_set, "not_consulted");
    let terminal = response
        .terminal_outcome
        .as_ref()
        .unwrap_or_else(|| panic!("a terminal outcome: {response:?}"));
    assert_eq!(terminal.state, "FAILED");
    assert_eq!(terminal.error.as_deref(), Some("card declined"));
    assert!(outcome.touched(), "a surfaced error must be audited");
}

// ── Decode exactly what is surfaced ──────────────
//
// The per-row activity facts carry `last_error` RAW so a LOSING row's
// encrypted error is never decrypted and never written to the
// `payload.decode_read` audit row. Only the winning verdict's error is
// decoded, and only when a decoder is active.

#[test]
fn only_the_surfaced_activity_error_is_decoded() {
    use autumn_harvest::stall_diagnosis::BlockedOn;

    let codecs = reversing_codecs();
    let encoded = encoded_error_envelope("card declined");

    // The winning verdict's error IS decoded, and the outcome is non-empty
    // so the caller's `payload.decode_read` audit row is written.
    let mut winner = BlockedOn::ActivityRetrying {
        activity_name: Some("charge_card".to_string()),
        attempt: 3,
        last_error: Some(encoded),
        next_attempt_at: None,
    };
    let outcome = decode_surfaced_activity_error(&mut winner, Some(&codecs));
    assert!(outcome.touched(), "a surfaced error must be audited");
    let BlockedOn::ActivityRetrying {
        last_error: Some(decoded),
        ..
    } = &winner
    else {
        panic!("verdict shape changed: {winner:?}");
    };
    assert_eq!(decoded, "card declined");
    assert!(
        !decoded.contains("_harvest_codec_envelope"),
        "the surfaced error must not leak the envelope: {decoded}"
    );
}

#[test]
fn a_losing_rows_error_is_never_decoded_or_audited() {
    use autumn_harvest::stall_diagnosis::BlockedOn;

    let codecs = reversing_codecs();
    // The fan-out case: a retrying row loses precedence to a paused-queue row, so its error never
    // reaches the caller.
    let mut winner = BlockedOn::ActivityQueuePaused {
        queue: "payments".to_string(),
        activity_name: Some("charge_card".to_string()),
    };
    let outcome = decode_surfaced_activity_error(&mut winner, Some(&codecs));
    assert!(
        !outcome.touched(),
        "an unsurfaced error must not write a decode audit row"
    );
}

#[test]
fn decode_is_a_noop_without_an_active_decoder() {
    use autumn_harvest::stall_diagnosis::BlockedOn;

    let encoded = encoded_error_envelope("card declined");
    let mut winner = BlockedOn::ActivityRetrying {
        activity_name: None,
        attempt: 1,
        last_error: Some(encoded.clone()),
        next_attempt_at: None,
    };
    let outcome = decode_surfaced_activity_error(&mut winner, None);
    assert!(!outcome.touched());
    let BlockedOn::ActivityRetrying {
        last_error: Some(unchanged),
        ..
    } = &winner
    else {
        panic!("verdict shape changed: {winner:?}");
    };
    assert_eq!(
        unchanged, &encoded,
        "with no decoder the stored bytes must be returned verbatim"
    );
}

#[test]
fn a_retrying_verdict_without_an_error_is_a_noop() {
    use autumn_harvest::stall_diagnosis::BlockedOn;

    let codecs = reversing_codecs();
    let mut winner = BlockedOn::ActivityRetrying {
        activity_name: None,
        attempt: 1,
        last_error: None,
        next_attempt_at: None,
    };
    let outcome = decode_surfaced_activity_error(&mut winner, Some(&codecs));
    assert!(!outcome.touched());
}

// ── Stall diagnosis — derivation helpers ──────────────────

#[test]
fn circuit_cooldown_until_derives_an_absolute_deadline() {
    let now = jiff::Timestamp::now();
    let at = circuit_cooldown_until(now, 30.0).expect("30s is representable");
    assert_eq!((at - now).as_secs(), 30);
}

#[test]
fn circuit_cooldown_until_degrades_on_unrepresentable_input() {
    // A missing `cooldown_until` is already the documented shape for a
    // force-opened breaker, so degrading is never a lie. But it must never
    // panic or wrap.
    let now = jiff::Timestamp::now();
    for bad in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, -1.0, 1e30] {
        assert!(
            circuit_cooldown_until(now, bad).is_none(),
            "{bad} must not yield a cooldown"
        );
    }
    // Zero is representable and simply means "probe now".
    assert_eq!(circuit_cooldown_until(now, 0.0), Some(now));
}

#[test]
fn contributing_reasons_union_across_rows_not_just_the_winner() {
    use autumn_harvest::stall_diagnosis::PendingActivityFacts;
    // Slot A: paused queue (the highest-ranked verdict, so `blocked_on`
    // names it). Slot B: no live poller. The `no_live_worker` condition
    // holds and MUST still be surfaced — that is the endpoint's whole
    // "100% of the time it holds" guarantee.
    let base = |queue: &str| PendingActivityFacts {
        activity_name: Some("send_email".to_string()),
        queue: queue.to_string(),
        task_state: "PENDING".to_string(),
        claimant_is_live: None,
        attempt: 1,
        last_error: None,
        scheduled_at: jiff::Timestamp::now() - jiff::SignedDuration::from_secs(10),
        rate_limit_key: None,
        concurrency_key: None,
        queue_paused: false,
        activity_paused: false,
        has_live_worker: true,
        circuit_phase: None,
        circuit_cooldown_until: None,
        circuit_forced_open: false,
        rate_limit_saturated: false,
        rate_limit_bucket_missing: false,
        concurrency_saturated: false,
    };
    let mut a = base("paused-q");
    a.queue_paused = true;
    let mut b = base("dead-q");
    b.has_live_worker = false;

    let reasons = contributing_reasons_for(&[a, b], jiff::Timestamp::now());
    assert!(
        reasons.iter().any(|r| r == "queue_paused"),
        "expected queue_paused in {reasons:?}"
    );
    assert!(
        reasons.iter().any(|r| r == "no_live_worker"),
        "a lower-ranked sibling's cause must not be hidden behind the winner: {reasons:?}"
    );
}

#[test]
fn contributing_reasons_skip_claim_gates_for_a_claimed_row() {
    use autumn_harvest::stall_diagnosis::PendingActivityFacts;
    // A row a live worker already holds is running; reporting `queue_paused`
    // next to `health: healthy` would be self-contradictory.
    let facts = PendingActivityFacts {
        activity_name: Some("send_email".to_string()),
        queue: "email".to_string(),
        task_state: "RUNNING".to_string(),
        claimant_is_live: None,
        attempt: 1,
        last_error: None,
        scheduled_at: jiff::Timestamp::now() - jiff::SignedDuration::from_secs(10),
        rate_limit_key: None,
        concurrency_key: None,
        queue_paused: true,
        activity_paused: false,
        has_live_worker: true,
        circuit_phase: None,
        circuit_cooldown_until: None,
        circuit_forced_open: false,
        rate_limit_saturated: false,
        rate_limit_bucket_missing: false,
        concurrency_saturated: false,
    };
    assert_eq!(
        contributing_reasons_for(&[facts], jiff::Timestamp::now()),
        [] as [std::string::String; 0]
    );
}

#[test]
fn contributing_reasons_report_an_orphaned_claimed_row() {
    use autumn_harvest::stall_diagnosis::PendingActivityFacts;
    // The converse: a claimed row whose fleet is gone is an orphan. Worker liveness is not a
    // claim-time gate, so it holds for a claimed row too.
    let facts = PendingActivityFacts {
        activity_name: Some("send_email".to_string()),
        queue: "email".to_string(),
        task_state: "RUNNING".to_string(),
        claimant_is_live: None,
        attempt: 1,
        last_error: None,
        scheduled_at: jiff::Timestamp::now() - jiff::SignedDuration::from_secs(10),
        rate_limit_key: None,
        concurrency_key: None,
        queue_paused: false,
        activity_paused: false,
        has_live_worker: false,
        circuit_phase: None,
        circuit_cooldown_until: None,
        circuit_forced_open: false,
        rate_limit_saturated: false,
        rate_limit_bucket_missing: false,
        concurrency_saturated: false,
    };
    assert_eq!(
        contributing_reasons_for(&[facts], jiff::Timestamp::now()),
        vec!["no_live_worker".to_string()]
    );
}

#[test]
fn contributing_reasons_use_claimant_liveness_for_a_held_row() {
    use autumn_harvest::stall_diagnosis::PendingActivityFacts;
    // A row held by its own claimant, which has begun graceful shutdown. It
    // is `Draining`, so it claims nothing new but IS finishing this row.
    // Queue-level claim eligibility is false, but the claimant is alive and
    // the classifier reports `healthy_in_progress`. So `no_live_worker` must
    // NOT appear, or the reason codes would contradict the headline verdict.
    let facts = PendingActivityFacts {
        activity_name: Some("send_email".to_string()),
        queue: "email".to_string(),
        task_state: "RUNNING".to_string(),
        claimant_is_live: Some(true),
        attempt: 1,
        last_error: None,
        scheduled_at: jiff::Timestamp::now() - jiff::SignedDuration::from_secs(10),
        rate_limit_key: None,
        concurrency_key: None,
        queue_paused: false,
        activity_paused: false,
        // Nothing *Active* covers the queue, so a PENDING row here would
        // genuinely be `no_live_worker`.
        has_live_worker: false,
        circuit_phase: None,
        circuit_cooldown_until: None,
        circuit_forced_open: false,
        rate_limit_saturated: false,
        rate_limit_bucket_missing: false,
        concurrency_saturated: false,
    };
    assert!(
        contributing_reasons_for(&[facts], jiff::Timestamp::now()).is_empty(),
        "a held row whose own claimant is alive is progressing; \
             reporting no_live_worker would contradict `healthy_in_progress`"
    );
}

#[test]
fn contributing_reasons_report_an_orphan_even_when_an_active_peer_covers_the_queue() {
    use autumn_harvest::stall_diagnosis::PendingActivityFacts;
    // The mirror image: the recorded claimant is gone (a poison-pill orphan) while a healthy Active
    // peer still covers the queue. A peer cannot pick up an already-claimed row, so the classifier
    // reports `activity_no_worker` and the reason code must be present.
    let facts = PendingActivityFacts {
        activity_name: Some("send_email".to_string()),
        queue: "email".to_string(),
        task_state: "RUNNING".to_string(),
        claimant_is_live: Some(false),
        attempt: 1,
        last_error: None,
        scheduled_at: jiff::Timestamp::now() - jiff::SignedDuration::from_secs(10),
        rate_limit_key: None,
        concurrency_key: None,
        queue_paused: false,
        activity_paused: false,
        // An Active peer covers the queue, so claim eligibility is true.
        has_live_worker: true,
        circuit_phase: None,
        circuit_cooldown_until: None,
        circuit_forced_open: false,
        rate_limit_saturated: false,
        rate_limit_bucket_missing: false,
        concurrency_saturated: false,
    };
    assert_eq!(
        contributing_reasons_for(&[facts], jiff::Timestamp::now()),
        vec!["no_live_worker".to_string()],
        "an orphan held by a dead claimant must surface no_live_worker even \
             when a live Active peer covers the queue"
    );
}

#[test]
fn contributing_reasons_omit_circuit_open_once_the_organic_cooldown_clears_by_dispatch() {
    use autumn_harvest::stall_diagnosis::{BlockingCircuitPhase, PendingActivityFacts};
    // The headline verdict already skips `circuit_open` for an organic trip whose cooldown clears
    // by the row's own effective dispatch instant. The reason codes must agree, or the response
    // contradicts its documented "currently holds" contract.
    let now = jiff::Timestamp::now();
    let facts = PendingActivityFacts {
        activity_name: Some("charge_card".to_string()),
        queue: "billing".to_string(),
        task_state: "PENDING".to_string(),
        claimant_is_live: None,
        attempt: 1,
        last_error: Some("boom".to_string()),
        scheduled_at: now - jiff::SignedDuration::from_secs(10),
        rate_limit_key: None,
        concurrency_key: None,
        queue_paused: false,
        activity_paused: false,
        has_live_worker: true,
        circuit_phase: Some(BlockingCircuitPhase::Open),
        circuit_cooldown_until: Some(now - jiff::SignedDuration::from_secs(1)),
        circuit_forced_open: false,
        rate_limit_saturated: false,
        rate_limit_bucket_missing: false,
        concurrency_saturated: false,
    };
    let reasons = contributing_reasons_for(&[facts], now);
    assert!(
        !reasons.iter().any(|r| r == "circuit_open"),
        "an already-cleared organic cooldown must not contribute circuit_open: {reasons:?}"
    );
}

#[test]
fn contributing_reasons_still_report_circuit_open_before_the_organic_cooldown_clears() {
    use autumn_harvest::stall_diagnosis::{BlockingCircuitPhase, PendingActivityFacts};
    // The converse case: a cooldown that has not yet reached the
    // effective dispatch instant still fast-fails dispatch, so
    // `circuit_open` must still be reported.
    let now = jiff::Timestamp::now();
    let facts = PendingActivityFacts {
        activity_name: Some("charge_card".to_string()),
        queue: "billing".to_string(),
        task_state: "PENDING".to_string(),
        claimant_is_live: None,
        attempt: 1,
        last_error: Some("boom".to_string()),
        scheduled_at: now - jiff::SignedDuration::from_secs(10),
        rate_limit_key: None,
        concurrency_key: None,
        queue_paused: false,
        activity_paused: false,
        has_live_worker: true,
        circuit_phase: Some(BlockingCircuitPhase::Open),
        circuit_cooldown_until: Some(now + jiff::SignedDuration::from_secs(60)),
        circuit_forced_open: false,
        rate_limit_saturated: false,
        rate_limit_bucket_missing: false,
        concurrency_saturated: false,
    };
    let reasons = contributing_reasons_for(&[facts], now);
    assert!(
        reasons.iter().any(|r| r == "circuit_open"),
        "a still-cooling-down organic trip must contribute circuit_open: {reasons:?}"
    );
}

#[test]
fn contributing_reasons_report_circuit_open_for_a_forced_open_breaker_regardless_of_cooldown() {
    use autumn_harvest::stall_diagnosis::{BlockingCircuitPhase, PendingActivityFacts};
    // A forced-open breaker never admits a probe on a timer; only
    // `force-close` clears it. A stray `cooldown_until` must not exempt
    // it the way an organic trip's does.
    let now = jiff::Timestamp::now();
    let facts = PendingActivityFacts {
        activity_name: Some("charge_card".to_string()),
        queue: "billing".to_string(),
        task_state: "PENDING".to_string(),
        claimant_is_live: None,
        attempt: 1,
        last_error: Some("boom".to_string()),
        scheduled_at: now - jiff::SignedDuration::from_secs(10),
        rate_limit_key: None,
        concurrency_key: None,
        queue_paused: false,
        activity_paused: false,
        has_live_worker: true,
        circuit_phase: Some(BlockingCircuitPhase::Open),
        circuit_cooldown_until: Some(now - jiff::SignedDuration::from_secs(1)),
        circuit_forced_open: true,
        rate_limit_saturated: false,
        rate_limit_bucket_missing: false,
        concurrency_saturated: false,
    };
    let reasons = contributing_reasons_for(&[facts], now);
    assert!(
        reasons.iter().any(|r| r == "circuit_open"),
        "a forced-open breaker must still contribute circuit_open: {reasons:?}"
    );
}

/// The circuit registry is **in-process** (`circuit_breaker.rs`), and each
/// worker process builds its own (`HandlerRegistry::new`). So a local
/// snapshot describes only the local worker's breaker. It answers for a task
/// ONLY when the local worker is the sole worker that could claim it.
/// Otherwise a peer replica with a closed breaker can still dispatch it. A
/// fleet-wide stall report would then be a false positive on the flagship
/// verdict.
#[test]
fn local_circuit_snapshot_is_authoritative_only_for_a_sole_local_eligible_worker() {
    // The local worker is the sole eligible worker, so its breaker is the one dispatch consults.
    assert!(local_circuit_snapshot_is_authoritative(
        &["w-local"],
        Some("w-local")
    ));

    // A peer is also eligible. Its breaker may be closed, so the local snapshot cannot support a
    // fleet-wide verdict.
    assert!(!local_circuit_snapshot_is_authoritative(
        &["w-local", "w-peer"],
        Some("w-local")
    ));

    // The sole eligible worker is a different worker, so the local breaker does not apply to this
    // task.
    assert!(!local_circuit_snapshot_is_authoritative(
        &["w-peer"],
        Some("w-local")
    ));

    // No worker runs in this process (an API-only replica). Nothing drives the local registry, so
    // it describes no dispatcher.
    assert!(!local_circuit_snapshot_is_authoritative(&["w-peer"], None));

    // No eligible worker at all -- `activity_no_worker` outranks the
    // breaker anyway, but the predicate must not claim authority.
    assert!(!local_circuit_snapshot_is_authoritative(
        &[],
        Some("w-local")
    ));
}

/// A workflow task on a held queue, with the hold applying or not.
fn workflow_task_on_a_held_queue(held_by_queue_pause: bool) -> DiagnoseSnapshot {
    let mut snapshot = snapshot("RUNNING");
    snapshot.paused_queues.insert("decisions".to_string());
    snapshot.workflow_task = Some(DiagnoseWorkflowTask {
        state: "PENDING".to_string(),
        worker_id: None,
        queue_name: "decisions".to_string(),
        scheduled_at: snapshot.now - jiff::SignedDuration::from_secs(10),
        required_build_id: None,
        required_capabilities: None,
        session_id: None,
        sticky_worker_id: None,
        created_at: None,
        timer_fires_at: None,
        held_by_queue_pause,
    });
    snapshot
}

#[tokio::test]
async fn a_queue_hold_reports_a_held_workflow_task() {
    let snapshot = workflow_task_on_a_held_queue(true);
    let response = diagnose(snapshot, &FakeLiveness::live(), unused_replay).await;
    assert_eq!(kind(&response), Some("workflow_queue_paused"));
}

#[tokio::test]
async fn a_queue_hold_that_holds_no_workflow_task_leaves_it_claimable() {
    let snapshot = workflow_task_on_a_held_queue(false);
    let response = diagnose(snapshot, &FakeLiveness::live(), unused_replay).await;
    assert_eq!(kind(&response), Some("healthy_in_progress"));
}
