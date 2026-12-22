//! Unit tests of the backend-neutral diagnose finish.

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use autumn_harvest::awaitables::{Awaitable, AwaitableKind};
use autumn_harvest::payload_codec::{LossyDecodeOutcome, PayloadCodecs};
use autumn_harvest::stall_diagnosis::ExecutionHealth;

use super::{
    DiagnoseRun, DiagnoseSnapshot, DiagnoseTask, DiagnoseWorkflowTask, Liveness, TaskLiveness,
    WorkflowTaskLiveness, finish,
};
use crate::api::{WorkflowAwaitablesResponse, WorkflowDiagnoseResponse};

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
    F: FnOnce() -> Fut,
    Fut: Future<Output = ReplayResult>,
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
    assert!(response.contributing_reason_codes.is_empty());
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
    assert!(response.contributing_reason_codes.is_empty());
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
