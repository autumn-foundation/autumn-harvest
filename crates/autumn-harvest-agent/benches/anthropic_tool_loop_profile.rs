//! Deterministic instruction-count profile of `ClaudeModel::chat` over one
//! tool loop with thinking blocks.
//!
//! Wall-clock timing is not admissible on this machine. Drive the binary under
//! `valgrind --tool=callgrind` or `valgrind --tool=dhat`.
//!
//! # Workload
//!
//! One run has `ANTHROPIC_TOOL_LOOP_PROFILE_N` model turns over one growing
//! conversation. The conversation starts with a system prompt and a task of
//! 1,024 bytes each. The default model asks for adaptive thinking. So a local
//! server answers each turn as the API does then: a thinking block with a
//! signature, a text block and one `lookup` call. The loop then adds the
//! assistant message and a tool result of 1,024 bytes, as `agent_loop` does.
//!
//! Each answer holds a thinking block, so `ClaudeModel` keeps the raw turn.
//! Each later request replays each earlier raw turn by its turn key.
//!
//! The server is a plain HTTP/1.1 loop on a thread of the same process.
//! Callgrind counts its instructions too. The profile reports them apart.
//!
//! # Nondeterminism
//!
//! The model keeps its turns in a `HashMap` with a random seed. The HTTP
//! client and the runtime read clocks. No clock value or hash seed changes
//! the work, so two runs give totals within 0.1%. All other inputs are
//! fixed.
//!
//! # Running
//!
//! ```text
//! BIN=$(cargo bench -p autumn-harvest-agent --features anthropic \
//!   --bench anthropic_tool_loop_profile --no-run --message-format=json 2>/dev/null \
//!   | jq -r 'select(.reason=="compiler-artifact" and .target.name=="anthropic_tool_loop_profile") | .executable')
//! ANTHROPIC_TOOL_LOOP_PROFILE_N=100 valgrind --tool=callgrind --branch-sim=no \
//!   --cache-sim=no --callgrind-out-file=cg.out "$BIN"
//! ANTHROPIC_TOOL_LOOP_PROFILE_N=100 valgrind --tool=dhat --dhat-out-file=dhat.json "$BIN"
//! ```

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::thread;

use autumn_harvest_agent::anthropic::{ClaudeModel, Client};
use autumn_harvest_agent::{
    AgentModel, ChatMessage, ChatRequest, ChatRole, ContentPart, StopReason, ToolDefinition,
};
use serde_json::json;

/// The size of the system prompt, the task and each tool result, in bytes.
const TEXT_BYTES: usize = 1_024;

/// The size of the thinking text of each answer, in bytes.
const THINKING_BYTES: usize = 512;

/// The size of the signature of each thinking block, in bytes.
const SIGNATURE_BYTES: usize = 256;

/// The one tool of the loop. The server calls it on every turn.
const TOOL: &str = "lookup";

fn env_usize(key: &str, default: usize) -> usize {
    std::env::var(key).map_or(default, |value| {
        value
            .parse()
            .unwrap_or_else(|_| panic!("{key} must be an unsigned integer, got {value:?}"))
    })
}

/// Deterministic filler text of exactly `bytes` bytes, after `head`.
///
/// It uses the word list and the generator of `filler` in
/// `benches/agent_model_turn_profile.rs`.
fn filler(seed: u64, head: &str, bytes: usize) -> String {
    const WORDS: [&str; 16] = [
        "harvest", "cohort", "replay", "ledger", "tenant", "signal", "worker", "fence", "payload",
        "codec", "shard", "commit", "event", "history", "queue", "timer",
    ];
    let mut state = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
    let mut out = String::with_capacity(bytes + 16);
    out.push_str(head);
    while out.len() < bytes {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        let index = usize::try_from((state >> 33) % 16).expect("an index below 16 fits in usize");
        out.push(' ');
        out.push_str(WORDS[index]);
    }
    // Every word is ASCII, so any byte offset is a character boundary.
    out.truncate(bytes);
    out
}

/// The body of the answer to turn `turn`.
fn answer(turn: usize) -> Vec<u8> {
    let seed = u64::try_from(turn).expect("a turn index fits in u64");
    json!({
        "type": "message",
        "stop_reason": "tool_use",
        "content": [
            {
                "type": "thinking",
                "thinking": filler(seed, "think", THINKING_BYTES),
                "signature": filler(seed + 1, "sig", SIGNATURE_BYTES),
            },
            {"type": "text", "text": format!("Looking up item {turn}.")},
            {
                "type": "tool_use",
                "id": format!("toolu_{turn:06}"),
                "name": TOOL,
                "input": {"item": turn},
            },
        ],
        "usage": {"input_tokens": 100, "output_tokens": 50},
    })
    .to_string()
    .into_bytes()
}

/// Serve `turns` requests on `listener`, one connection each, in order.
fn serve(listener: &TcpListener, turns: usize) {
    for turn in 0..turns {
        let (socket, _) = listener.accept().expect("the server accepts a connection");
        let mut reader = BufReader::new(socket);
        let mut length = 0_usize;
        let mut line = String::new();
        loop {
            line.clear();
            reader
                .read_line(&mut line)
                .expect("the server reads a header");
            let header = line.trim_end();
            if header.is_empty() {
                break;
            }
            if let Some((name, value)) = header.split_once(':')
                && name.eq_ignore_ascii_case("content-length")
            {
                length = value.trim().parse().expect("a content length is a number");
            }
        }
        let mut body = vec![0_u8; length];
        reader
            .read_exact(&mut body)
            .expect("the server reads the body");
        let answer = answer(turn);
        let mut socket = reader.into_inner();
        write!(
            socket,
            "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
            answer.len()
        )
        .expect("the server writes the head");
        socket
            .write_all(&answer)
            .expect("the server writes the body");
    }
}

fn opening() -> ChatRequest {
    ChatRequest {
        messages: vec![
            ChatMessage::text(ChatRole::System, filler(1, "system", TEXT_BYTES)),
            ChatMessage::text(ChatRole::User, filler(2, "task", TEXT_BYTES)),
        ],
        tools: vec![ToolDefinition {
            name: TOOL.into(),
            description: "Look up one item.".into(),
            input_schema: json!({
                "type": "object",
                "properties": {"item": {"type": "integer"}},
                "required": ["item"],
            }),
        }],
        max_tokens: None,
        temperature: None,
        draw: None,
    }
}

fn main() {
    let turns = env_usize("ANTHROPIC_TOOL_LOOP_PROFILE_N", 100);
    let listener = TcpListener::bind("127.0.0.1:0").expect("the server binds a port");
    let url = format!(
        "http://{}/v1/messages",
        listener.local_addr().expect("the server has an address")
    );
    let server = thread::spawn(move || serve(&listener, turns));

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("the runtime builds");
    let client = Client::new("sk-ant-profile")
        .expect("the client builds")
        .endpoint(url);
    let model = ClaudeModel::with_client(client);
    let mut request = opening();
    let mut calls = 0_usize;
    runtime.block_on(async {
        for turn in 0..turns {
            let response = model.chat(&request).await.expect("the turn succeeds");
            assert_eq!(response.stop_reason, StopReason::ToolUse);
            let id = response
                .content
                .iter()
                .find_map(|part| match part {
                    ContentPart::ToolCall { id, .. } => Some(id.clone()),
                    _ => None,
                })
                .expect("each answer calls the tool");
            calls += 1;
            request.messages.push(ChatMessage {
                role: ChatRole::Assistant,
                content: response.content,
            });
            request.messages.push(ChatMessage {
                role: ChatRole::Tool,
                content: vec![ContentPart::ToolResult {
                    tool_call_id: id,
                    content: filler(
                        u64::try_from(turn).expect("a turn index fits in u64") + 3,
                        "result",
                        TEXT_BYTES,
                    ),
                }],
            });
        }
    });
    server.join().expect("the server thread ends");
    println!(
        "anthropic_tool_loop_profile: turns={turns} calls={calls} messages={}",
        request.messages.len()
    );
}
