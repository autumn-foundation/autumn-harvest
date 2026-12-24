//! Deterministic instruction/allocation-count profiling harness for a live
//! agent run on the SQLite backend, from the start to the last answer.
//!
//! Wall-clock timing is not admissible on this machine. Drive the binary under
//! `valgrind --tool=callgrind` or `valgrind --tool=dhat`.
//!
//! # Workload
//!
//! The replay benches of this crate measure the workflow side of a recorded
//! run. This bench measures the whole live run: the decisions, the model turn
//! activities, the tool activities and the SQLite commits. The model and the
//! tool are scripted, so the provider costs nothing. The database is a file in
//! a temporary directory, as an embedded app has it.
//! `AGENT_SQLITE_DRIVE_SHAPE` picks the run:
//!
//! - `loop` (default): one `agent_loop` run of `AGENT_SQLITE_DRIVE_N` tool
//!   rounds, then an answer.
//! - `session`: a durable agent gets `AGENT_SQLITE_DRIVE_N` user messages. The
//!   bench drives it after each message, as a chat server does. Each message
//!   makes one tool call, then an answer.
//!
//! Each tool result holds `AGENT_SQLITE_DRIVE_RESULT_BYTES` bytes (default
//! 1,024). The default N is 50.
//!
//! The bench function `drive` holds the measured work. Use
//! `--toggle-collect='*agent_sqlite_drive_profile::drive*'` to leave out the
//! schema build of the new database.
//!
//! # Running
//!
//! ```text
//! cargo bench -p autumn-harvest-agent --features sqlite \
//!   --bench agent_sqlite_drive_profile --no-run
//! AGENT_SQLITE_DRIVE_N=50 valgrind --tool=callgrind --branch-sim=no \
//!   --cache-sim=no --toggle-collect='*agent_sqlite_drive_profile::drive*' \
//!   target/release/deps/agent_sqlite_drive_profile-<hash>
//! ```

use std::fmt::Write as _;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

use autumn_harvest_agent::{
    AgentError, AgentHarness, AgentId, AgentModel, AgentOp, AgentProfile, AgentReport, AgentStop,
    AgentTask, ChatRequest, ChatResponse, ChatRole, ContentPart, FnTool, StopReason, TokenUsage,
    ToolEffect, sqlite,
};
use autumn_harvest_sqlite::{RunState, SqliteRuntime};
use serde_json::{Value, json};

/// The tool that each round calls.
const TOOL: &str = "search_orders";

/// The kind of the durable agent of the `session` shape.
const KIND: &str = "support";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Shape {
    Loop,
    Session,
}

impl Shape {
    fn from_env() -> Self {
        match std::env::var("AGENT_SQLITE_DRIVE_SHAPE").as_deref() {
            Err(_) | Ok("loop") => Self::Loop,
            Ok("session") => Self::Session,
            Ok(other) => {
                panic!("AGENT_SQLITE_DRIVE_SHAPE must be loop or session, got {other:?}")
            }
        }
    }
}

fn env_u32(key: &str, default: u32) -> u32 {
    std::env::var(key).map_or(default, |value| {
        value
            .parse()
            .unwrap_or_else(|_| panic!("{key} must be an unsigned integer, got {value:?}"))
    })
}

/// A model that asks for one tool call per round, then answers.
#[derive(Debug)]
struct LoopModel {
    shape: Shape,
    rounds: u32,
    turns: AtomicU32,
}

impl LoopModel {
    /// Whether turn `turn` calls the tool. A session alternates a call and an
    /// answer.
    const fn calls_tool(&self, turn: u32) -> bool {
        match self.shape {
            Shape::Loop => turn < self.rounds,
            Shape::Session => turn.is_multiple_of(2),
        }
    }
}

impl AgentModel for LoopModel {
    fn chat<'a>(
        &'a self,
        request: &'a ChatRequest,
    ) -> Pin<Box<dyn Future<Output = Result<ChatResponse, AgentError>> + Send + 'a>> {
        std::hint::black_box(request);
        let turn = self.turns.fetch_add(1, Ordering::SeqCst);
        let response = if self.calls_tool(turn) {
            ChatResponse {
                content: vec![
                    ContentPart::Text(format!(
                        "Page {turn} of the order history can hold the refund. I read it next."
                    )),
                    ContentPart::ToolCall {
                        id: format!("call-{turn:05}"),
                        name: TOOL.to_owned(),
                        arguments: json!({
                            "customer": "cust-0042",
                            "query": "refund status",
                            "page": turn,
                        }),
                    },
                ],
                stop_reason: StopReason::ToolUse,
                usage: TokenUsage::new(1_200, 40),
            }
        } else {
            ChatResponse {
                content: vec![ContentPart::Text(format!(
                    "Turn {turn}: the refund of the last order waits for review."
                ))],
                stop_reason: StopReason::EndTurn,
                usage: TokenUsage::new(1_200, 60),
            }
        };
        Box::pin(std::future::ready(Ok(response)))
    }
}

/// The text of the tool result for `page`, exactly `bytes` long.
///
/// Each page has other text, so the loop guard sees no repeat.
fn tool_result(page: u64, bytes: usize) -> String {
    let mut text = String::with_capacity(bytes + 128);
    let mut line = 0_u64;
    while text.len() < bytes {
        write!(
            text,
            "order ord-{page:05}-{line:02}: shipped 2026-09-{day:02}, total {cents} cents, \
             refund requested, status pending review; ",
            day = 1 + (page + line) % 28,
            cents = 1_000 + (page * 37 + line * 11) % 90_000,
        )
        .expect("a write to a String never fails");
        line += 1;
    }
    text.truncate(bytes);
    text
}

fn harness(model: Arc<LoopModel>, result_bytes: usize) -> AgentHarness {
    AgentHarness::new(model)
        .tool(
            FnTool::new(
                TOOL,
                "Search the orders of a customer.",
                json!({
                    "type": "object",
                    "properties": {
                        "customer": {"type": "string"},
                        "query": {"type": "string"},
                        "page": {"type": "integer"},
                    },
                    "required": ["customer", "query"],
                }),
                move |input: Value| async move {
                    let page = input["page"].as_u64().unwrap_or_default();
                    Ok(json!(tool_result(page, result_bytes)))
                },
            )
            .effect(ToolEffect::ReadOnly)
            .shared(),
        )
        .agent(
            AgentProfile::new(KIND)
                .system("You are a support agent. Use the tools. Answer in one short paragraph."),
        )
}

/// Run the workload. This is the measured function.
#[inline(never)]
fn drive(tokio: &tokio::runtime::Runtime, rt: &mut SqliteRuntime, shape: Shape, n: u32) {
    match shape {
        Shape::Loop => {
            let task =
                AgentTask::new("Find the refund status of the last order of customer cust-0042.")
                    .system(
                        "You are a support agent. Use the tools. Answer in one short paragraph.",
                    )
                    .max_steps(n);
            let exec = sqlite::start(rt, &task).expect("the run starts");
            let state = tokio
                .block_on(rt.run_until_blocked(exec))
                .expect("the run drives");
            let RunState::Completed(output) = state else {
                panic!("the run must complete, got {state:?}");
            };
            let report: AgentReport =
                serde_json::from_value(output).expect("the output is a report");
            assert_eq!(report.stop, AgentStop::Completed, "the run must complete");
            assert_eq!(report.tool_calls, n, "every call must run");
        }
        Shape::Session => {
            let agent = AgentId::new(KIND, "acct-profile").expect("a valid agent id");
            for message in 0..n {
                let op = AgentOp::message(format!(
                    "Message {message}: what is the state of the refund of my last order?"
                ));
                sqlite::send(rt, &agent, &op, None).expect("the message is sent");
                let state = tokio
                    .block_on(sqlite::drive(rt, &agent))
                    .expect("the agent drives");
                assert!(
                    matches!(state, Some(RunState::WaitingSignal(_))),
                    "the agent must wait for the next message, got {state:?}"
                );
            }
        }
    }
}

fn main() {
    let shape = Shape::from_env();
    let n = env_u32("AGENT_SQLITE_DRIVE_N", 50);
    let result_bytes = env_u32("AGENT_SQLITE_DRIVE_RESULT_BYTES", 1_024) as usize;
    // The agent activities need a multi-thread runtime. The drive itself
    // runs on this thread, so one worker is enough.
    let tokio = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .expect("a multi-thread runtime builds");
    let dir = tempfile::tempdir().expect("a temporary directory");
    let model = Arc::new(LoopModel {
        shape,
        rounds: n,
        turns: AtomicU32::new(0),
    });
    let mut rt = SqliteRuntime::open(dir.path().join("agent.db")).expect("the database opens");
    sqlite::register(&mut rt, Arc::new(harness(Arc::clone(&model), result_bytes)));

    drive(&tokio, &mut rt, shape, n);

    let turns = model.turns.load(Ordering::SeqCst);
    let expected = match shape {
        Shape::Loop => n + 1,
        Shape::Session => {
            let agent = AgentId::new(KIND, "acct-profile").expect("a valid agent id");
            let state = tokio
                .block_on(sqlite::state(&rt, &agent))
                .expect("the state reads")
                .expect("the agent runs");
            let last = state
                .transcript
                .last()
                .expect("the transcript has messages");
            assert_eq!(last.role, ChatRole::Assistant, "the last message answers");
            2 * n
        }
    };
    assert_eq!(turns, expected, "each turn must ask the model once");
    println!("agent_sqlite_drive_profile: shape={shape:?} n={n} model_turns={turns}");
}
