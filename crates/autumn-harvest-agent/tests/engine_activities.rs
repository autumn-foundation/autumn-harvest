//! The activities on the engine path: the `#[activity]` handlers read the
//! harness from worker state, as `HarvestBuilder::state` installs it.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unnecessary_literal_bound
)]

mod common;

use std::any::TypeId;
use std::collections::HashMap;
use std::sync::Arc;

use autumn_harvest::context::{ActivityContext, SharedStateMap};
use autumn_harvest::failure::parse_typed_payload;
use autumn_harvest_agent::workflow::{agent_model_turn_info, agent_tool_call_info};
use autumn_harvest_agent::{AgentError, AgentModel, ChatRequest, ChatResponse};
use autumn_harvest_agent::{
    AgentHarness, ChatMessage, ChatRole, ModelTurn, ModelTurnRequest, Rule, StopReason, TokenUsage,
    ToolCall, ToolCallRequest, ToolDecision, ToolEffect, ToolOutcome, ToolRules,
};
use common::{MemStore, Recorder, ScriptedModel, answer, calls, recorded_tool, response_cache};
use serde_json::json;

/// A scripted model that names itself and prices each call.
#[derive(Debug)]
struct PricedModel(Arc<ScriptedModel>);

impl AgentModel for PricedModel {
    fn chat<'a>(
        &'a self,
        request: &'a ChatRequest,
    ) -> autumn_harvest_agent::model::BoxFuture<'a, Result<ChatResponse, AgentError>> {
        self.0.chat(request)
    }

    fn model_id(&self) -> Option<&str> {
        Some("test-model-1")
    }

    fn cost_usd_micros(&self, usage: &TokenUsage) -> Option<u64> {
        Some(u64::from(usage.input_tokens) * 3 + u64::from(usage.output_tokens) * 15)
    }
}

fn with_harness(harness: AgentHarness) -> ActivityContext {
    let mut state: SharedStateMap = HashMap::new();
    state.insert(TypeId::of::<AgentHarness>(), Box::new(harness));
    ActivityContext::new_test_with_state(Arc::new(state))
}

fn turn_request() -> ModelTurnRequest {
    ModelTurnRequest {
        skills: false,
        allowed_effects: None,
        tool_guidance: std::collections::BTreeMap::new(),
        run_id: "run-1".into(),
        session_id: None,
        steps_used: 0,
        max_steps: 4,
        usage: TokenUsage::default(),
        messages: vec![ChatMessage::text(ChatRole::User, "go")],
        max_output_tokens: Some(64),
        read_only: false,
        unattended: false,
        memory_scope: None,
        extra_tools: Vec::new(),
        tenant: None,
        agent: None,
        allowed_tools: None,
        flow_labels: std::collections::BTreeSet::new(),
        flow_released: autumn_harvest_agent::Released::new(),
        interruptible: false,
        model: None,
        mesh: None,
        prefix: None,
        remember: false,
        stream: false,
        draw: None,
        rev: None,
    }
}

#[tokio::test]
async fn the_model_turn_handler_records_the_reply_and_each_decision() {
    let recorder = Arc::new(Recorder::default());
    let model = ScriptedModel::new(vec![calls(
        &[("r", "read", json!({})), ("w", "write", json!({}))],
        3,
    )]);
    let harness = AgentHarness::new(model.clone())
        .tool(recorded_tool("read", ToolEffect::ReadOnly, &recorder))
        .tool(recorded_tool("write", ToolEffect::Write, &recorder))
        .policy(Arc::new(
            ToolRules::new().effect(ToolEffect::Write, Rule::Ask),
        ))
        .temperature(0.5);
    let ctx = with_harness(harness);

    let info = agent_model_turn_info();
    let raw = (info.handler)(&ctx, serde_json::to_value(turn_request()).unwrap())
        .await
        .unwrap();
    let turn: ModelTurn = serde_json::from_value(raw).unwrap();

    assert_eq!(turn.stop, StopReason::ToolUse);
    assert_eq!(turn.usage.input_tokens, 3);
    assert_eq!(turn.calls().len(), 2);
    assert_eq!(turn.decisions[0], ToolDecision::Allow);
    assert!(matches!(
        turn.decisions[1],
        ToolDecision::RequireApproval { .. }
    ));
    let sent = &model.requests()[0];
    assert_eq!(sent.max_tokens, Some(64));
    assert_eq!(sent.temperature, Some(0.5));
    assert_eq!(sent.tools.len(), 2);
    assert_eq!(recorder.runs(), Vec::<serde_json::Value>::new());
}

/// The engine-path handler serves a repeat from the cache, per tenant
/// (issue #1998). A test context has no run row, so the request tenant
/// scopes the key.
#[tokio::test]
async fn the_model_turn_handler_serves_a_repeat_from_the_cache() {
    let model = ScriptedModel::named("m-1", vec![answer("one", 3), answer("two", 3)]);
    let store = Arc::new(MemStore::default());
    let harness = AgentHarness::new(model.clone()).response_cache(response_cache(&store));
    let ctx = with_harness(harness);
    let info = agent_model_turn_info();
    let turn = |tenant: &str| {
        let request = ModelTurnRequest {
            tenant: Some(tenant.to_owned()),
            ..turn_request()
        };
        (info.handler)(&ctx, serde_json::to_value(request).unwrap())
    };

    let first: ModelTurn = serde_json::from_value(turn("a").await.unwrap()).unwrap();
    let repeat: ModelTurn = serde_json::from_value(turn("a").await.unwrap()).unwrap();
    let other: ModelTurn = serde_json::from_value(turn("b").await.unwrap()).unwrap();

    assert!(!first.cache_hit);
    assert!(repeat.cache_hit);
    assert_eq!(repeat.content, first.content);
    assert_eq!(repeat.usage, TokenUsage::default());
    assert!(!other.cache_hit);
    assert_eq!(other.text(), "two");
    assert_eq!(model.calls(), 2);
}

#[tokio::test]
async fn the_tool_handler_runs_the_named_tool_with_its_context() {
    let recorder = Arc::new(Recorder::default());
    let harness = AgentHarness::new(ScriptedModel::new(Vec::new())).tool(recorded_tool(
        "read",
        ToolEffect::ReadOnly,
        &recorder,
    ));
    let ctx = with_harness(harness);
    let request = ToolCallRequest {
        skill: None,
        allowed_effects: None,
        run_id: "run-1".into(),
        session_id: None,
        step: 0,
        memory_scope: None,
        read_only: false,
        allowed_tools: None,
        labels: None,
        flow_labels: std::collections::BTreeSet::new(),
        call: ToolCall {
            id: "c1".into(),
            name: "read".into(),
            arguments: json!({"k": 1}),
        },
        workspace: None,
        probe_effects: None,
        principal: None,
        authorization_waits: 0,
        rev: None,
        approval: None,
        precondition: None,
        undo_intent: None,
        entry_digest: None,
    };

    let info = agent_tool_call_info();
    let raw = (info.handler)(&ctx, serde_json::to_value(request).unwrap())
        .await
        .unwrap();
    let outcome: ToolOutcome = serde_json::from_value(raw).unwrap();

    assert!(!outcome.is_error);
    assert_eq!(recorder.runs(), vec![json!({"k": 1})]);
}

fn tool_request(name: &str) -> ToolCallRequest {
    ToolCallRequest {
        skill: None,
        allowed_effects: None,
        run_id: "run-1".into(),
        session_id: None,
        step: 0,
        memory_scope: None,
        read_only: false,
        allowed_tools: None,
        labels: None,
        flow_labels: std::collections::BTreeSet::new(),
        call: ToolCall {
            id: "c1".into(),
            name: name.into(),
            arguments: json!({}),
        },
        workspace: None,
        probe_effects: None,
        principal: None,
        authorization_waits: 0,
        rev: None,
        approval: None,
        precondition: None,
        undo_intent: None,
        entry_digest: None,
    }
}

/// A tool that answers the time left of its call, in whole seconds.
fn clock_tool() -> Arc<dyn autumn_harvest_agent::Tool> {
    autumn_harvest_agent::FnTool::with_context(
        "clock",
        "The time left.",
        json!({"type": "object"}),
        |_input, ctx| async move { Ok(json!(ctx.time_left().map(|left| left.as_secs()))) },
    )
    .effect(ToolEffect::ReadOnly)
    .shared()
}

/// The tool sees the attempt deadline less the save reserve (issue
/// #3018). A 90-second attempt is shorter than four reserves, so it keeps a
/// quarter as the reserve, and the tool sees 67.5 seconds.
#[tokio::test]
async fn the_tool_handler_hands_the_attempt_deadline_to_the_tool() {
    let harness = AgentHarness::new(ScriptedModel::new(Vec::new())).tool(clock_tool());
    let deadline = jiff::Timestamp::now() + jiff::SignedDuration::from_secs(90);
    let ctx = with_harness(harness).with_deadline(Some(deadline));
    let raw = (agent_tool_call_info().handler)(
        &ctx,
        serde_json::to_value(tool_request("clock")).unwrap(),
    )
    .await
    .unwrap();
    let outcome: ToolOutcome = serde_json::from_value(raw).unwrap();
    let left: u64 = serde_json::from_str(&outcome.content).unwrap();
    assert!(
        (60..=67).contains(&left),
        "the tool sees the attempt deadline less the reserve: {left}"
    );
}

#[tokio::test]
async fn an_attempt_without_a_deadline_gives_the_tool_none() {
    let harness = AgentHarness::new(ScriptedModel::new(Vec::new())).tool(clock_tool());
    let ctx = with_harness(harness);
    let raw = (agent_tool_call_info().handler)(
        &ctx,
        serde_json::to_value(tool_request("clock")).unwrap(),
    )
    .await
    .unwrap();
    let outcome: ToolOutcome = serde_json::from_value(raw).unwrap();
    assert_eq!(outcome.content, "null");
}

#[tokio::test]
async fn the_harness_hands_the_tool_its_cancellation() {
    let wait = autumn_harvest_agent::FnTool::with_context(
        "wait",
        "Wait for the cancellation.",
        json!({"type": "object"}),
        |_input, ctx| async move {
            ctx.cancel.cancelled().await;
            Ok(json!("stopped"))
        },
    )
    .effect(ToolEffect::ReadOnly)
    .shared();
    let harness = AgentHarness::new(ScriptedModel::new(Vec::new())).tool(wait);
    let cancel = tokio_util::sync::CancellationToken::new();
    let call = harness.tool_call_with(tool_request("wait"), cancel.clone(), None);
    let stop = async {
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        cancel.cancel();
    };
    let (outcome, ()) = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        tokio::join!(call, stop)
    })
    .await
    .expect("the token reaches the tool");
    let outcome = outcome.unwrap();
    assert!(!outcome.is_error, "{outcome:?}");
    assert_eq!(outcome.content, json!("stopped").to_string());
}

/// A mesh spend that a test sets.
#[derive(Debug, Default)]
struct SetSpend(std::sync::atomic::AtomicU64);

impl autumn_harvest_agent::MeshSpend for SetSpend {
    fn spent<'a>(
        &'a self,
        _mesh: &'a str,
        _since: autumn_harvest::time::Timestamp,
    ) -> autumn_harvest_agent::BoxFuture<'a, Result<autumn_harvest_agent::Spend, AgentError>> {
        let tokens = self.0.load(std::sync::atomic::Ordering::SeqCst);
        Box::pin(std::future::ready(Ok(autumn_harvest_agent::Spend {
            tokens,
            cost_usd_micros: 0,
        })))
    }
}

/// A spent mesh cap refuses a live call, and lets a cache hit through
/// (issue #2913).
#[tokio::test]
async fn a_spent_mesh_cap_lets_a_cache_hit_through() {
    let model = ScriptedModel::named("m-1", vec![answer("one", 3), answer("two", 3)]);
    let store = Arc::new(MemStore::default());
    let spend = Arc::new(SetSpend::default());
    let harness = AgentHarness::new(model.clone())
        .response_cache(response_cache(&store))
        .mesh_budget(autumn_harvest_agent::MeshBudget::daily("support").max_tokens(10))
        .mesh_spend(Arc::clone(&spend) as _);
    let ctx = with_harness(harness);
    let info = agent_model_turn_info();
    let turn = |text: &str| {
        let request = ModelTurnRequest {
            mesh: Some("support".to_owned()),
            messages: vec![ChatMessage::text(ChatRole::User, text)],
            ..turn_request()
        };
        (info.handler)(&ctx, serde_json::to_value(request).unwrap())
    };

    let first: ModelTurn = serde_json::from_value(turn("go").await.unwrap()).unwrap();
    assert!(!first.cache_hit);
    spend.0.store(100, std::sync::atomic::Ordering::SeqCst);

    let repeat: ModelTurn =
        serde_json::from_value(turn("go").await.expect("a hit passes")).unwrap();
    assert!(repeat.cache_hit);
    assert_eq!(repeat.content, first.content);

    let refused = turn("other").await.expect_err("a live call is refused");
    assert!(
        refused.contains(autumn_harvest_agent::mesh_control::MESH_BUDGET_EXCEEDED),
        "{refused}"
    );
    assert_eq!(model.calls(), 1);
}

#[tokio::test]
async fn a_worker_without_a_harness_fails_the_call_and_names_the_fix() {
    let ctx = ActivityContext::new_test();
    let info = agent_model_turn_info();
    let err = (info.handler)(&ctx, serde_json::to_value(turn_request()).unwrap())
        .await
        .unwrap_err();
    let failure = parse_typed_payload(&err).expect("a typed failure");
    assert!(failure.non_retryable, "a retry cannot install the harness");
    assert_eq!(failure.error_type, "AgentHarnessMissing");
    assert!(failure.message.contains("HarvestBuilder::state"));
}

#[test]
fn the_activities_declare_their_retry_and_timeout() {
    let model = agent_model_turn_info();
    assert_eq!(model.name, "agent_model_turn");
    assert!(model.default_start_to_close.is_some());
    assert_eq!(model.default_retry_policy.unwrap().max_attempts, 4);
    let tool = agent_tool_call_info();
    assert_eq!(tool.name, "agent_tool_call");
    assert_eq!(tool.default_retry_policy.unwrap().max_attempts, 1);
}

#[tokio::test]
async fn a_model_call_over_its_budget_is_a_retryable_failure() {
    #[derive(Debug)]
    struct Stalled;
    impl autumn_harvest_agent::AgentModel for Stalled {
        fn chat<'a>(
            &'a self,
            _request: &'a autumn_harvest_agent::ChatRequest,
        ) -> std::pin::Pin<
            Box<
                dyn std::future::Future<
                        Output = Result<
                            autumn_harvest_agent::ChatResponse,
                            autumn_harvest_agent::AgentError,
                        >,
                    > + Send
                    + 'a,
            >,
        > {
            Box::pin(std::future::pending())
        }
    }

    let harness =
        AgentHarness::new(Arc::new(Stalled)).model_timeout(std::time::Duration::from_millis(20));
    let ctx = with_harness(harness);
    let err =
        (agent_model_turn_info().handler)(&ctx, serde_json::to_value(turn_request()).unwrap())
            .await
            .unwrap_err();
    let failure = parse_typed_payload(&err).expect("a typed failure");
    assert_eq!(failure.error_type, "ModelTimeout");
    assert!(
        !failure.non_retryable,
        "a slow provider may answer next time"
    );
}

#[test]
fn the_engine_registration_builds() {
    use autumn_harvest::builder::HarvestBuilder;
    use autumn_harvest_agent::{activities, workflows};

    let built = HarvestBuilder::new()
        .workflows(workflows())
        .activities(activities())
        .state(AgentHarness::new(ScriptedModel::new(Vec::new())))
        .build();
    // The `eval` feature adds the refine run `agent_refine` (issue #2380).
    let refine = usize::from(cfg!(feature = "eval"));
    assert_eq!(built.workflow_count(), 9 + refine);
    assert!(built.state::<AgentHarness>().is_some());
    let names: Vec<&str> = activities().iter().map(|a| a.name).collect();
    let refine_steps = [
        "agent_refine_start",
        "agent_refine_probe",
        "agent_refine_compose",
        "agent_refine_select",
        "agent_refine_adopt",
        "agent_refine_decide",
        "agent_refine_trial",
    ];
    let (core, steps) = names.split_at(names.len() - refine_steps.len() * refine);
    assert_eq!(steps, &refine_steps[..refine_steps.len() * refine]);
    assert_eq!(
        core,
        [
            "agent_model_turn",
            "agent_tool_call",
            "agent_tool_reconcile",
            "agent_tool_capture",
            "agent_tool_effect",
            "agent_tool_compensate",
            "agent_compensation_admit",
            "agent_compensation_close",
            "agent_memory_snapshot",
            "agent_deliver",
            "agent_approval_notice",
            "agent_authorization_notice",
            "agent_precheck",
            "agent_discover_peers",
            "agent_profile",
            "agent_profile_overlay",
            "agent_memory_reset",
            "agent_memory_count",
            "agent_transcript_count",
            "agent_transcript_erase",
            "agent_workspace_retain",
            "agent_workspace_reset",
            "agent_workspace_floor",
            "agent_refine_propose",
            "agent_sampling_policy",
            "agent_refine_policy",
            "agent_score",
            "agent_answer_check",
            "agent_sample_score",
            "agent_sweep_items",
            "agent_vote_key",
            "agent_consolidate_read",
            "agent_consolidate_turn",
            "agent_consolidate_write",
            "agent_consolidate_due",
            "agent_episode_append",
            "agent_episode_reset",
            "agent_refine_lesson",
            "agent_lesson_match",
            "agent_lesson_erase",
        ]
    );
    let flows: Vec<&str> = workflows().iter().map(|w| w.name).collect();
    let (core, refine_flow) = flows.split_at(flows.len() - refine);
    assert_eq!(refine_flow, &["agent_refine"][..refine]);
    assert_eq!(
        core,
        [
            autumn_harvest_agent::WORKFLOW_NAME,
            autumn_harvest_agent::heartbeat::HEARTBEAT_WORKFLOW_NAME,
            autumn_harvest_agent::AGENT_WORKFLOW_NAME,
            autumn_harvest_agent::sampling::DRAWS_WORKFLOW_NAME,
            autumn_harvest_agent::sampling::SAMPLE_WORKFLOW_NAME,
            autumn_harvest_agent::sampling::SWEEP_WORKFLOW_NAME,
            autumn_harvest_agent::CONSOLIDATE_WORKFLOW_NAME,
            autumn_harvest_agent::CONSOLIDATE_ALL_WORKFLOW_NAME,
            autumn_harvest_agent::AGENT_COMPENSATION_WORKFLOW,
        ]
    );
}

#[tokio::test]
async fn the_memory_handler_renders_the_snapshot_of_the_scope() {
    use autumn_harvest_agent::memory::{InMemoryMemoryStore, MemoryScope};
    use autumn_harvest_agent::workflow::agent_memory_snapshot_info;

    let harness = AgentHarness::new(ScriptedModel::new(Vec::new()))
        .memory(Arc::new(InMemoryMemoryStore::new()));
    let ctx = with_harness(harness);
    let raw = (agent_memory_snapshot_info().handler)(
        &ctx,
        serde_json::to_value(MemoryScope::new("u1")).unwrap(),
    )
    .await
    .unwrap();
    let snapshot: String = serde_json::from_value(raw).unwrap();
    assert!(snapshot.contains("block=\"user\""), "{snapshot}");
}

#[tokio::test]
async fn a_memory_scope_without_a_store_is_a_permanent_failure() {
    use autumn_harvest_agent::memory::MemoryScope;
    use autumn_harvest_agent::workflow::agent_memory_snapshot_info;

    let ctx = with_harness(AgentHarness::new(ScriptedModel::new(Vec::new())));
    let err = (agent_memory_snapshot_info().handler)(
        &ctx,
        serde_json::to_value(MemoryScope::new("u1")).unwrap(),
    )
    .await
    .unwrap_err();
    let failure = parse_typed_payload(&err).expect("a typed failure");
    assert_eq!(failure.error_type, "MemoryStoreMissing");
    assert!(failure.non_retryable);
}

#[tokio::test]
async fn the_precheck_handler_runs_every_tick_without_a_precheck() {
    use autumn_harvest_agent::heartbeat::HeartbeatTask;
    use autumn_harvest_agent::workflow::agent_precheck_info;

    let ctx = with_harness(AgentHarness::new(ScriptedModel::new(Vec::new())));
    let raw =
        (agent_precheck_info().handler)(&ctx, serde_json::to_value(HeartbeatTask::new()).unwrap())
            .await
            .unwrap();
    assert_eq!(raw, json!(true));
}

#[tokio::test]
async fn the_deliver_handler_hands_the_report_to_the_delivery() {
    use autumn_harvest_agent::delivery::{Report, ReportSource};
    use autumn_harvest_agent::workflow::agent_deliver_info;
    use autumn_harvest_agent::{AgentStop, RunId};

    let ctx = with_harness(AgentHarness::new(ScriptedModel::new(Vec::new())));
    let report = Report {
        source: ReportSource::Run,
        run_id: RunId::new("run-1"),
        segment: 0,
        session_id: None,
        text: "done".into(),
        stop: AgentStop::Completed,
    };
    let raw = (agent_deliver_info().handler)(&ctx, serde_json::to_value(report).unwrap())
        .await
        .unwrap();
    assert_eq!(raw, serde_json::Value::Null);
}

#[tokio::test]
async fn a_huge_tool_error_still_fits_the_result_cap() {
    use autumn_harvest::builder::DEFAULT_MAX_ACTIVITY_RESULT_BYTES;
    use autumn_harvest_agent::{AgentError, ErrorKind, FnTool};

    let failing = FnTool::new(
        "fail",
        "Fails with a huge message.",
        json!({"type": "object"}),
        |_input| async {
            // Control characters and quotes escape to the most JSON bytes.
            let message = "\u{0}\"".repeat(2 * 1024 * 1024);
            Err::<serde_json::Value, _>(AgentError::new(ErrorKind::Tool, message))
        },
    )
    .effect(ToolEffect::ReadOnly)
    .shared();
    let harness = AgentHarness::new(ScriptedModel::new(Vec::new()))
        .tool(failing)
        .tool_output_limit(usize::MAX);
    let outcome = harness
        .tool_call(ToolCallRequest {
            skill: None,
            allowed_effects: None,
            run_id: "run-1".into(),
            session_id: None,
            step: 0,
            memory_scope: None,
            read_only: false,
            allowed_tools: None,
            labels: None,
            flow_labels: std::collections::BTreeSet::new(),
            call: ToolCall {
                id: "c".into(),
                name: "fail".into(),
                arguments: json!({}),
            },
            workspace: None,
            probe_effects: None,
            principal: None,
            authorization_waits: 0,
            rev: None,
            approval: None,
            precondition: None,
            undo_intent: None,
            entry_digest: None,
        })
        .await
        .unwrap();

    assert!(outcome.is_error);
    let size = serde_json::to_vec(&outcome).unwrap().len() as u64;
    assert!(size <= DEFAULT_MAX_ACTIVITY_RESULT_BYTES, "{size}");
    let body: serde_json::Value = serde_json::from_str(&outcome.content).unwrap();
    assert!(body["error"].as_str().unwrap().ends_with("…[truncated]"));
}

#[tokio::test]
async fn a_stalled_policy_denies_the_call_instead_of_hanging_the_turn() {
    #[derive(Debug)]
    struct Stalled;
    impl autumn_harvest_agent::ToolPolicy for Stalled {
        fn decide<'a>(
            &'a self,
            _call: &'a ToolCall,
            _tool: Option<&'a dyn autumn_harvest_agent::Tool>,
            _info: &'a autumn_harvest_agent::RunInfo,
        ) -> futures::future::BoxFuture<'a, ToolDecision> {
            Box::pin(std::future::pending())
        }
    }

    let model = ScriptedModel::new(vec![calls(&[("c", "read", json!({}))], 1)]);
    let harness = AgentHarness::new(model)
        .policy(Arc::new(Stalled))
        .policy_timeout(std::time::Duration::from_millis(20));
    let turn = harness.model_turn(turn_request()).await.unwrap();

    assert!(
        matches!(&turn.decisions[0], ToolDecision::Deny { reason } if reason.contains("did not decide")),
        "{:?}",
        turn.decisions
    );
}

#[tokio::test]
async fn one_deadline_bounds_every_policy_decision_of_a_turn() {
    #[derive(Debug)]
    struct Stalled;
    impl autumn_harvest_agent::ToolPolicy for Stalled {
        fn decide<'a>(
            &'a self,
            _call: &'a ToolCall,
            _tool: Option<&'a dyn autumn_harvest_agent::Tool>,
            _info: &'a autumn_harvest_agent::RunInfo,
        ) -> futures::future::BoxFuture<'a, ToolDecision> {
            Box::pin(std::future::pending())
        }
    }

    let many: Vec<(String, String)> = (0..20)
        .map(|i| (format!("c{i}"), "read".to_owned()))
        .collect();
    let list: Vec<(&str, &str, serde_json::Value)> = many
        .iter()
        .map(|(id, name)| (id.as_str(), name.as_str(), json!({})))
        .collect();
    let model = ScriptedModel::new(vec![calls(&list, 1)]);
    let budget = std::time::Duration::from_millis(100);
    let harness = AgentHarness::new(model)
        .policy(Arc::new(Stalled))
        .policy_timeout(budget);

    let started = std::time::Instant::now();
    let turn = harness.model_turn(turn_request()).await.unwrap();
    let elapsed = started.elapsed();

    assert_eq!(turn.decisions.len(), 20);
    assert!(
        turn.decisions
            .iter()
            .all(|d| matches!(d, ToolDecision::Deny { .. })),
        "{:?}",
        turn.decisions
    );
    // Twenty calls share one budget. They do not each wait for it.
    assert!(elapsed < budget * 5, "{elapsed:?}");
}

#[tokio::test]
async fn the_model_turn_handler_records_one_ledger_call() {
    let model = ScriptedModel::new(vec![calls(&[("r", "read", json!({}))], 3)]);
    let harness = AgentHarness::new(Arc::new(PricedModel(model)));
    let ctx = with_harness(harness);

    let info = agent_model_turn_info();
    (info.handler)(&ctx, serde_json::to_value(turn_request()).unwrap())
        .await
        .unwrap();

    let ledger = ctx.llm_calls();
    assert_eq!(ledger.len(), 1, "{ledger:?}");
    assert_eq!(ledger[0].model(), "test-model-1");
    assert_eq!(ledger[0].input_tokens(), 3);
    assert_eq!(ledger[0].output_tokens(), 0);
    assert_eq!(ledger[0].cost_usd_micros(), Some(9));
    assert!(ledger[0].latency().is_some(), "the turn times the call");
}

/// A response cache hit calls no model and spends no tokens, so it records
/// no ledger call (issues #1996 and #1998).
#[tokio::test]
async fn a_cache_hit_records_no_ledger_call() {
    let model = ScriptedModel::named("m-1", vec![answer("one", 3)]);
    let store = Arc::new(MemStore::default());
    let harness = AgentHarness::new(model.clone()).response_cache(response_cache(&store));
    let ctx = with_harness(harness);
    let info = agent_model_turn_info();
    let request = ModelTurnRequest {
        tenant: Some("a".to_owned()),
        ..turn_request()
    };

    let first: ModelTurn = serde_json::from_value(
        (info.handler)(&ctx, serde_json::to_value(&request).unwrap())
            .await
            .unwrap(),
    )
    .unwrap();
    let repeat: ModelTurn = serde_json::from_value(
        (info.handler)(&ctx, serde_json::to_value(&request).unwrap())
            .await
            .unwrap(),
    )
    .unwrap();

    assert!(!first.cache_hit);
    assert!(repeat.cache_hit);
    assert_eq!(model.calls(), 1);
    let ledger = ctx.llm_calls();
    assert_eq!(ledger.len(), 1, "only the miss records a call: {ledger:?}");
    assert_eq!(ledger[0].model(), "m-1");
    assert_eq!(ledger[0].input_tokens(), 3);
}

#[tokio::test]
async fn a_model_with_no_name_or_price_records_an_unpriced_unknown_call() {
    let model = ScriptedModel::new(vec![calls(&[], 5)]);
    let ctx = with_harness(AgentHarness::new(model));

    let info = agent_model_turn_info();
    (info.handler)(&ctx, serde_json::to_value(turn_request()).unwrap())
        .await
        .unwrap();

    let ledger = ctx.llm_calls();
    assert_eq!(ledger.len(), 1, "{ledger:?}");
    assert_eq!(
        ledger[0].model(),
        autumn_harvest_agent::model::UNKNOWN_MODEL_ID
    );
    assert_eq!(ledger[0].input_tokens(), 5);
    assert_eq!(ledger[0].cost_usd_micros(), None);
}

#[tokio::test]
async fn a_failed_model_turn_records_no_ledger_call() {
    let model = ScriptedModel::new(Vec::new());
    let ctx = with_harness(AgentHarness::new(model));

    let info = agent_model_turn_info();
    let result = (info.handler)(&ctx, serde_json::to_value(turn_request()).unwrap()).await;
    assert!(result.is_err());
    assert_eq!(ctx.llm_calls(), Vec::new());
}

/// A scripted model with a fixed id.
#[derive(Debug)]
struct IdModel(Arc<ScriptedModel>, &'static str);

impl AgentModel for IdModel {
    fn chat<'a>(
        &'a self,
        request: &'a ChatRequest,
    ) -> autumn_harvest_agent::model::BoxFuture<'a, Result<ChatResponse, AgentError>> {
        self.0.chat(request)
    }

    fn model_id(&self) -> Option<&str> {
        Some(self.1)
    }
}

// OpenRouter names a moving alias with a leading `~`. The ledger records it
// as it is, not as "unknown".
#[tokio::test]
async fn an_openrouter_alias_records_the_turn_under_its_own_id() {
    let model = ScriptedModel::new(vec![calls(&[], 7)]);
    let ctx = with_harness(AgentHarness::new(Arc::new(IdModel(
        model,
        "~google/gemini-neon-latest",
    ))));

    let info = agent_model_turn_info();
    (info.handler)(&ctx, serde_json::to_value(turn_request()).unwrap())
        .await
        .unwrap();

    let ledger = ctx.llm_calls();
    assert_eq!(ledger.len(), 1, "{ledger:?}");
    assert_eq!(ledger[0].model(), "~google/gemini-neon-latest");
}

#[tokio::test]
async fn a_refused_model_id_still_records_the_turn_as_unknown() {
    let model = ScriptedModel::new(vec![calls(&[], 7)]);
    let ctx = with_harness(AgentHarness::new(Arc::new(IdModel(
        model,
        "a model id with spaces",
    ))));

    let info = agent_model_turn_info();
    let result = (info.handler)(&ctx, serde_json::to_value(turn_request()).unwrap()).await;
    assert!(result.is_ok(), "a ledger refusal never fails the turn");

    let ledger = ctx.llm_calls();
    assert_eq!(ledger.len(), 1, "{ledger:?}");
    assert_eq!(
        ledger[0].model(),
        autumn_harvest_agent::model::UNKNOWN_MODEL_ID
    );
    assert_eq!(ledger[0].input_tokens(), 7);
}

#[tokio::test]
async fn a_read_only_call_refuses_a_write_tool_at_run_time() {
    let recorder = Arc::new(Recorder::default());
    let harness = AgentHarness::new(ScriptedModel::new(Vec::new())).tool(recorded_tool(
        "write",
        ToolEffect::Write,
        &recorder,
    ));
    let outcome = harness
        .tool_call(ToolCallRequest {
            skill: None,
            allowed_effects: None,
            run_id: "run-1".into(),
            session_id: None,
            step: 0,
            memory_scope: None,
            read_only: true,
            allowed_tools: None,
            labels: None,
            flow_labels: std::collections::BTreeSet::new(),
            call: ToolCall {
                id: "c".into(),
                name: "write".into(),
                arguments: json!({}),
            },
            workspace: None,
            probe_effects: None,
            principal: None,
            authorization_waits: 0,
            rev: None,
            approval: None,
            precondition: None,
            undo_intent: None,
            entry_digest: None,
        })
        .await
        .unwrap();
    assert!(outcome.is_error);
    assert!(outcome.content.contains("may only read"));
    assert_eq!(recorder.runs(), Vec::<serde_json::Value>::new());
}

/// A model that reports a cost above the ledger limit.
#[derive(Debug)]
struct OverpricedModel(Arc<ScriptedModel>);

impl AgentModel for OverpricedModel {
    fn chat<'a>(
        &'a self,
        request: &'a ChatRequest,
    ) -> autumn_harvest_agent::model::BoxFuture<'a, Result<ChatResponse, AgentError>> {
        self.0.chat(request)
    }

    fn model_id(&self) -> Option<&str> {
        Some("test-model-1")
    }

    fn cost_usd_micros(&self, _usage: &TokenUsage) -> Option<u64> {
        Some(u64::MAX)
    }
}

#[tokio::test]
async fn a_refused_cost_still_records_the_turn_as_unpriced() {
    let model = ScriptedModel::new(vec![calls(&[], 11)]);
    let ctx = with_harness(AgentHarness::new(Arc::new(OverpricedModel(model))));

    let info = agent_model_turn_info();
    let result = (info.handler)(&ctx, serde_json::to_value(turn_request()).unwrap()).await;
    assert!(result.is_ok(), "a ledger refusal never fails the turn");

    let ledger = ctx.llm_calls();
    assert_eq!(ledger.len(), 1, "{ledger:?}");
    assert_eq!(
        ledger[0].model(),
        "test-model-1",
        "the valid model id stays"
    );
    assert_eq!(ledger[0].input_tokens(), 11);
    assert_eq!(ledger[0].cost_usd_micros(), None, "the bad cost is dropped");
}

/// A reply over the result cap must not fail the activity with a
/// non-retryable `PayloadTooLarge`, because the model call is paid for
/// (issue #2040).
#[tokio::test]
async fn a_reply_over_the_result_cap_is_a_typed_outcome_not_a_failed_activity() {
    let model = ScriptedModel::named("test-model-1", vec![answer(&"y".repeat(8_192), 5)]);
    let ctx = with_harness(AgentHarness::new(model).max_result_bytes(2_048));

    let info = agent_model_turn_info();
    let raw = (info.handler)(&ctx, serde_json::to_value(turn_request()).unwrap())
        .await
        .expect("the reply is a typed outcome, not a failure");

    assert!(raw.to_string().len() <= 2_048, "{}", raw.to_string().len());
    let turn: ModelTurn = serde_json::from_value(raw).unwrap();
    assert!(turn.oversized);
    assert_eq!(turn.content, Vec::new());
    assert_eq!(turn.usage.input_tokens, 5, "the paid call stays counted");
    assert_eq!(ctx.llm_calls().len(), 1, "the ledger still has the call");
}

/// A policy reason is free text. A huge one is cut before the reply is
/// dropped.
#[tokio::test]
async fn a_huge_decision_reason_is_cut_to_fit_the_result_cap() {
    let recorder = Arc::new(Recorder::default());
    let model = ScriptedModel::new(vec![calls(&[("r", "read", json!({}))], 3)]);
    let harness = AgentHarness::new(model)
        .tool(recorded_tool("read", ToolEffect::ReadOnly, &recorder))
        .policy(common::CountingPolicy::new(ToolDecision::Deny {
            reason: "r".repeat(64 * 1024),
        }))
        .max_result_bytes(4_096);

    let turn = harness.model_turn(turn_request()).await.unwrap();

    assert!(!turn.oversized);
    assert!(serde_json::to_vec(&turn).unwrap().len() <= 4_096);
    assert_eq!(turn.calls().len(), 1, "the call is kept");
    let [ToolDecision::Deny { reason }] = turn.decisions.as_slice() else {
        panic!("one decision for the one call: {:?}", turn.decisions);
    };
    assert!(reason.ends_with("…[truncated]"), "{}", reason.len());
}

/// A worker reads a result cap of zero as no cap (issue #2040).
#[tokio::test]
async fn a_zero_result_cap_leaves_a_big_reply_and_a_big_tool_result_alone() {
    let model = ScriptedModel::new(vec![answer(&"y".repeat(8_192), 5)]);
    let harness = AgentHarness::new(model)
        .max_result_bytes(0)
        .tool_output_limit(usize::MAX)
        .tool(
            autumn_harvest_agent::FnTool::new(
                "big",
                "Returns a large result.",
                json!({"type": "object"}),
                |_input| async { Ok(json!("z".repeat(50_000))) },
            )
            .effect(ToolEffect::ReadOnly)
            .shared(),
        );

    let turn = harness.model_turn(turn_request()).await.unwrap();
    assert!(!turn.oversized);
    assert_eq!(turn.text().len(), 8_192);

    let outcome = harness
        .tool_call(ToolCallRequest {
            skill: None,
            allowed_effects: None,
            run_id: "run-1".into(),
            session_id: None,
            step: 0,
            memory_scope: None,
            read_only: false,
            allowed_tools: None,
            labels: None,
            flow_labels: std::collections::BTreeSet::new(),
            call: ToolCall {
                id: "c".into(),
                name: "big".into(),
                arguments: json!({}),
            },
            workspace: None,
            probe_effects: None,
            principal: None,
            authorization_waits: 0,
            rev: None,
            approval: None,
            precondition: None,
            undo_intent: None,
            entry_digest: None,
        })
        .await
        .unwrap();
    assert!(outcome.content.len() >= 50_000, "{}", outcome.content.len());
    assert!(!outcome.content.ends_with("…[truncated]"));
}

/// A judge scorer: one judge call, then its reply text as the score.
#[derive(Debug)]
struct ReplyScore;

impl autumn_harvest_agent::Scorer for ReplyScore {
    fn id(&self) -> &str {
        "reply"
    }

    fn score<'a>(
        &'a self,
        input: &'a autumn_harvest_agent::ScoreInput,
        cx: &'a autumn_harvest_agent::ScoreContext<'_>,
    ) -> autumn_harvest_agent::model::BoxFuture<'a, Result<autumn_harvest_agent::Verdict, AgentError>>
    {
        Box::pin(async move {
            let request = ChatRequest {
                messages: vec![ChatMessage::text(ChatRole::User, input.answer.clone())],
                tools: Vec::new(),
                max_tokens: None,
                temperature: None,
                draw: None,
            };
            let reply = cx.chat(None, &request).await?;
            let text: String = reply
                .content
                .iter()
                .filter_map(|part| match part {
                    autumn_harvest_agent::ContentPart::Text(text) => Some(text.as_str()),
                    _ => None,
                })
                .collect();
            autumn_harvest_agent::Verdict::score(text.parse().unwrap_or(f64::NAN))
        })
    }
}

fn score_request(scorer: &str) -> serde_json::Value {
    use autumn_harvest_agent::{AgentStop, ScoreInput, ScoreRequest};
    let input = ScoreInput::new("Rate it.", "An answer.", AgentStop::Completed);
    serde_json::to_value(ScoreRequest::new(scorer, input)).unwrap()
}

#[tokio::test]
async fn the_score_handler_records_each_judge_call_on_the_context() {
    use autumn_harvest_agent::{Verdict, agent_score_info};

    let model = ScriptedModel::new(vec![answer("0.4", 9)]);
    let harness =
        AgentHarness::new(Arc::new(PricedModel(Arc::clone(&model)))).scorer(Arc::new(ReplyScore));
    let ctx = with_harness(harness);
    let out = (agent_score_info().handler)(&ctx, score_request("reply"))
        .await
        .unwrap();
    let verdict: Verdict = serde_json::from_value(out).unwrap();
    assert_eq!(verdict, Verdict::score(0.4).unwrap());
    assert_eq!(model.calls(), 1);
    let calls = ctx.llm_calls();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].model(), "test-model-1");
}

#[tokio::test]
async fn the_score_handler_fails_a_nan_score_with_decode() {
    use autumn_harvest_agent::agent_score_info;

    let model = ScriptedModel::new(vec![answer("not a number", 9)]);
    let harness = AgentHarness::new(Arc::new(PricedModel(model))).scorer(Arc::new(ReplyScore));
    let ctx = with_harness(harness);
    let err = (agent_score_info().handler)(&ctx, score_request("reply"))
        .await
        .unwrap_err();
    let failure = parse_typed_payload(&err).expect("a typed failure");
    assert_eq!(failure.error_type, "Decode");
    assert!(failure.non_retryable);
    // The context holds the call. The engine writes no row for a failed
    // attempt.
    assert_eq!(ctx.llm_calls().len(), 1);
}
