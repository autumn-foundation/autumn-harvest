//! The startup lint log of issue #2992.
//!
//! This test has its own binary on purpose. Tracing caches the interest of
//! each callsite for the whole process. When another test thread registers a
//! lint callsite first, the cache can miss the scoped subscriber of this test.
//! The event then never reaches the log, so the test failed about once in 30
//! runs in the shared `agent_reversibility` binary. One test in one process
//! has no other thread to race.

use std::sync::{Arc, Mutex};

use autumn_harvest_agent::memory::MemoryTool;
use autumn_harvest_agent::model::{AgentModel, BoxFuture, ChatRequest, ChatResponse};
use autumn_harvest_agent::reversibility::Fence;
use autumn_harvest_agent::reversibility::Reversibility::{Clean, Residue, Unknown};
use autumn_harvest_agent::{
    AgentError, AgentHarness, ErrorKind, FnTool, InMemoryMemoryStore, MemoryScope, Tool,
    ToolContext, ToolEffect,
};
use serde_json::{Value, json};

/// An app tool named `name` with the declarations that `declare` sets.
fn tool(name: &str, declare: impl FnOnce(FnTool) -> FnTool) -> Arc<dyn Tool> {
    let base = FnTool::new(name, "An app tool.", json!({"type": "object"}), |_| async {
        Ok(Value::Null)
    })
    .effect(ToolEffect::Write);
    declare(base).shared()
}

/// A tool that claims a remote fence and declares no fence case (issue #3040).
#[derive(Debug)]
struct Unproven;

impl Tool for Unproven {
    fn name(&self) -> &'static str {
        "unproven"
    }

    fn description(&self) -> &'static str {
        "Claims a fence with no proof."
    }

    fn input_schema(&self) -> Value {
        json!({"type": "object"})
    }

    fn effect(&self) -> ToolEffect {
        ToolEffect::Write
    }

    fn captures(&self) -> bool {
        true
    }

    fn fence(&self) -> Fence {
        Fence::VersionCas
    }

    fn execute<'a>(
        &'a self,
        _input: Value,
        _ctx: &'a ToolContext,
    ) -> BoxFuture<'a, Result<Value, AgentError>> {
        Box::pin(std::future::ready(Ok(json!({}))))
    }
}

/// A model that the lint test never calls.
#[derive(Debug)]
struct NoModel;

impl AgentModel for NoModel {
    fn chat<'a>(
        &'a self,
        _request: &'a ChatRequest,
    ) -> BoxFuture<'a, Result<ChatResponse, AgentError>> {
        let err = AgentError::new(ErrorKind::Config, "the lint test calls no model");
        Box::pin(std::future::ready(Err(err)))
    }
}

/// A log sink that keeps every line.
#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Log {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for Log {
    type Writer = Self;

    fn make_writer(&'a self) -> Self::Writer {
        self.clone()
    }
}

#[test]
fn the_harness_logs_each_finding_and_keeps_each_tool() {
    let log = Log::default();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(log.clone())
        .with_ansi(false)
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);

    let mut tools = vec![
        tool("plain", |t| t),
        tool("unknown", |t| t.reversibility(Unknown)),
        tool("keyed", FnTool::idempotent),
        tool("unkeyed", FnTool::retriable),
        tool("residue", |t| t.reversibility(Residue).idempotent()),
        tool("clean_retry", |t| t.reversibility(Clean).retriable()),
    ];
    let names: Vec<String> = tools.iter().map(|tool| tool.name().to_owned()).collect();
    tools.push(Arc::new(MemoryTool::new(
        Arc::new(InMemoryMemoryStore::new()),
        MemoryScope::new("agent:decl"),
    )));
    tools.push(Arc::new(Unproven));
    let harness = AgentHarness::new(Arc::new(NoModel)).tools(tools);
    for name in &names {
        assert!(harness.has_tool(name), "the harness keeps {name}");
    }

    let text = String::from_utf8(log.0.lock().unwrap().clone()).unwrap();
    let lines: Vec<&str> = text.lines().collect();
    let line = |tool: &str, code: &str| {
        lines
            .iter()
            .find(|line| line.contains(&format!("tool=\"{tool}\"")) && line.contains(code))
            .copied()
            .unwrap_or_else(|| panic!("no {code} line for {tool}: {text}"))
    };
    assert!(line("plain", "undeclared").contains("WARN"));
    assert!(line("unknown", "undeclared").contains("WARN"));
    assert!(line("residue", "clamped").contains("WARN"));
    assert!(line("clean_retry", "clamped").contains("WARN"));
    assert!(line("unkeyed", "unsafe_retriable").contains("ERROR"));
    assert!(line("clean_retry", "unsafe_retriable").contains("ERROR"));
    assert!(line("unproven", "no_fence_case").contains("WARN"));
    assert!(!text.contains("tool=\"keyed\""), "{text}");
    assert!(!text.contains("tool=\"memory\""), "{text}");
}
