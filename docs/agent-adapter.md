# Durable agents: the agent adapter

`autumn-harvest-agent` runs an agent as a durable workflow (issue #1973).
The agent loop is the workflow. Each model call and each tool call is an
activity. A human approval is a durable wait.

A crash costs at most the one step that was in flight. A restart reads every
completed model call, policy decision and tool call from history. It does not
pay for them again.

The crate owns its agent primitives: `AgentModel`, `Tool`, `ToolPolicy`,
`Approval` and the message types. They follow the shape of the
`autumn-plugin-agent` primitives, but the crate does not depend on it. It
depends on the core engine only, with no default features.
[ADR 0006](adr/0006-agent-adapter-framework.md) records why.

Each Rust example compiles as written, and CI checks this (issue #2482). An
example takes each value from your app as a function parameter. The type of
the parameter shows what to pass.

## 1. The mapping

```mermaid
flowchart LR
  T[AgentTask] --> W["workflow agent_loop"]
  W -->|ModelTurnRequest| M["activity agent_model_turn\nAgentModel::chat + ToolPolicy::decide"]
  M -->|ModelTurn: reply + one decision per call| W
  W -->|Allow| X["activity agent_tool_call\nTool::execute"]
  W -->|RequireApproval| S["signal tool_approval:round:position:call_id\nwith a deadline"]
  S -->|Approve or Edit| X
  S -->|Reject or timeout| W
  W -->|Deny| W
  X -->|ToolOutcome| W
  W --> R[AgentReport]
```

| Agent concept | Engine primitive | What history records |
|---|---|---|
| The loop and its budgets | Workflow `agent_loop` | `AgentTask` in, `AgentReport` out |
| One model call | Activity `agent_model_turn` | The reply and the policy decision for each call |
| One tool call | Activity `agent_tool_call` | The tool result, cut to fit the result cap |
| "Ask a person first" | Signal with a deadline | The `Approval`, or the timeout |

## 2. Run it on SQLite

The example needs no API key and no network. It drives a run to its
approval wait, drops the runtime as a crash would, opens the file again,
approves, and finishes:

```sh
cargo run -p autumn-harvest-agent --features sqlite --example sqlite_agent
```

```text
waiting on tool_approval:0:1:write_1 for call Some("write_1")
  write_note ran with {"text":"remember the milk"}
stop:   Completed
answer: The note is saved.
model calls: 1 before the restart, 1 after it
```

The core of the example follows. `model` is the `AgentModel` of your provider:

```rust
use std::sync::Arc;
use autumn_harvest_agent::{
    AgentHarness, AgentModel, AgentTask, Approval, FnTool, Rule, ToolEffect, ToolRules, sqlite,
};
use autumn_harvest_sqlite::{RunState, SqliteRuntime};
use serde_json::{Value, json};

async fn save_a_note(model: Arc<dyn AgentModel>) -> Result<RunState, Box<dyn std::error::Error>> {
    // A harness takes each tool as an `Arc<dyn Tool>`. `shared` returns that type.
    let write_note = FnTool::new(
        "write_note",
        "Replace the note.",
        json!({"type": "object", "properties": {"text": {"type": "string"}}}),
        |input: Value| async move {
            println!("  write_note ran with {input}");
            Ok(json!({"saved": true}))
        },
    )
    .effect(ToolEffect::Write)
    .shared();
    let harness = AgentHarness::new(model)
        .tool(write_note)
        .policy(Arc::new(ToolRules::new().effect(ToolEffect::Write, Rule::Ask)));

    let mut rt = SqliteRuntime::open("agent.db")?;
    sqlite::register(&mut rt, Arc::new(harness));
    let exec = sqlite::start(&mut rt, &AgentTask::new("Save a note."))?;

    if let RunState::WaitingSignal(signal) = rt.run_until_blocked(exec).await? {
        // Show the call to a person, then send the decision.
        sqlite::decide(&mut rt, exec, &signal, &Approval::Approve)?;
    }
    Ok(rt.run_until_blocked(exec).await?)
}
```

`sqlite::register` takes a `SqliteRuntime` that the app owns. It captures
the harness in synchronous closures. Each closure runs its async body with
`block_in_place`, so use a multi-thread Tokio runtime.

### Under `HarvestPlugin`

An autumn-web app on SQLite needs no runtime of its own. The neutral
`register` adds the workflows, the activities and the harness to a
`HarvestBuilder`. It needs no backend feature:

```rust
use std::sync::Arc;
use autumn_harvest::builder::HarvestBuilder;
use autumn_harvest_agent::{AgentHarness, AgentModel, register};

fn agents(model: Arc<dyn AgentModel>) -> HarvestBuilder {
    register(HarvestBuilder::new(), AgentHarness::new(model))
}
```

`HarvestPlugin::agent(harness)` calls it on the builder of the plugin, on
either backend. On SQLite the driver gives the harness to each
`#[activity]` body as state.
The module `autumn_harvest_plugin::sqlite::agent` sends ops and decisions
through the `HarvestSqlite` handle. It has `send`, `delete`,
`current_run`, `state` and `decide`. See
["The durable agent"](sqlite-plugin.md#the-durable-agent).

The next step is a mesh of agents. The example `sqlite_mesh` adds a peer, a
mandate and a refused delegation to the `sqlite_agent` story. Read
["Run a small mesh"](agent-mesh.md#run-a-small-mesh).

## 3. Run it on Postgres

Register the workflows and the activities. Install the harness as worker
state, because the activities read it with `ActivityContext::state`.
`register(builder, harness)` does all three in one call. So does
`HarvestPlugin::agent(harness)`:

```rust
use std::sync::Arc;
use autumn_harvest::builder::{BuiltHarvest, HarvestBuilder};
use autumn_harvest_agent::{
    AgentHarness, AgentModel, Rule, Tool, ToolEffect, ToolRules, activities, workflows,
};

fn worker(client: Arc<dyn AgentModel>, lookup: Arc<dyn Tool>) -> BuiltHarvest {
    let harness = AgentHarness::new(client)
        .tool(lookup)
        .policy(Arc::new(ToolRules::new().effect(ToolEffect::Write, Rule::Ask)));

    HarvestBuilder::new()
        .workflows(workflows())
        .activities(activities())
        .state(harness)
        .build()
}
```

Section 2 shows how `FnTool::shared` makes a tool such as `lookup`.

`workflows()` returns `agent_loop`, `agent_heartbeat` and the durable
`agent` (section 15). `activities()` returns `agent_model_turn`,
`agent_tool_call`, `agent_tool_reconcile` (section 5), `agent_tool_capture`,
`agent_tool_effect`, `agent_tool_compensate` (section 29),
`agent_memory_snapshot`, `agent_deliver`,
`agent_approval_notice` (section 5), `agent_authorization_notice`
(section 5), `agent_precheck`,
`agent_discover_peers`, `agent_profile`, `agent_profile_overlay`
(section 15), `agent_memory_reset`,
`agent_workspace_retain`, `agent_workspace_reset`, `agent_workspace_floor`,
`agent_refine_propose` (section 16) and `agent_score` (section 17).
The test `the_engine_registration_builds` builds this
exact registration.

### The `postgres` module

The `postgres` feature adds the module `postgres`. It mirrors `sqlite`
function by function: `register`, `start`, `start_heartbeat`, `decide`,
`send`, `delete`, `current_run`, `state`, `LedgerSpend` and `pause_mesh`. A
worker drives each run, so a function records a start or a signal and
returns. It does not drive the run. `wait_run` and `wait_for` take the place
of `sqlite::drive`.

The example needs a database that it may migrate, and no API key. It runs a
worker in the process. The first worker stops at the approval wait, as a
crashed process does. A second worker takes the approval and finishes:

```sh
export DATABASE_URL=postgres://postgres:postgres@localhost:5432/harvest
cargo run -p autumn-harvest-agent --features postgres --example postgres_agent
```

```text
waiting on tool_approval:0:1:write_1 for call Some("write_1")
  write_note ran with {"text":"remember the milk"}
stop:   Completed
answer: The note is saved.
model calls: 1 before the restart, 1 after it
agent support/acct-42: 2 ops, 26 tokens, last answer Some("Your order ships tomorrow.")
```

The core of it:

```rust
use std::time::Duration;
use autumn_harvest::builder::HarvestBuilder;
use autumn_harvest::worker::DbPool;
use autumn_harvest_agent::postgres::{self, PostgresAgents, RunState};
use autumn_harvest_agent::{AgentHarness, AgentTask, Approval};

// On each worker:
fn worker(harness: AgentHarness) -> HarvestBuilder {
    postgres::register(HarvestBuilder::new(), harness)
}

// In the app:
async fn save_a_note(pool: DbPool) -> Result<RunState, Box<dyn std::error::Error>> {
    // `wait_run` returns `Running` when `limit` passes first.
    let limit = Duration::from_secs(60);
    let pg = PostgresAgents::single(pool);
    let exec = postgres::start(&pg, &AgentTask::new("Save a note.")).await?;
    if let RunState::WaitingSignal(signal) = postgres::wait_run(&pg, exec, limit).await? {
        // Show the call to a person, then send the decision.
        postgres::decide(&pg, exec, &signal, &Approval::Approve).await?;
    }
    Ok(postgres::wait_run(&pg, exec, limit).await?)
}
```

| Function | What it does |
|---|---|
| `PostgresAgents::single(pool)` | Targets one database. Each run lands on shard 0. |
| `PostgresAgents::sharded(&pools, router)` | Targets a sharded fleet. Pass the pools and the router of the workers. |
| `with_codecs`, `with_queue` | Use the payload codecs and the queue of the workers. The default queue is `default`. |
| `run_state`, `wait_run` | Where one run stands: `Completed`, `Failed`, `WaitingSignal`, `Ended` or `Running`. |
| `pending_approvals` | The approval signals that one run waits for now. |
| `wait_for` | Waits until the state of a durable agent passes a test. |

- `pending_approvals` reads the history of the run. Each approval wait has
  a deadline timer, `__signal_timeout:<seq>:<signal name>`. A wait is open
  until its timer fires or is cancelled, or its signal arrives. A decision
  that is queued but not yet read also closes it. The queued signals are
  read before the history, so a decision that a worker consumes between the
  reads still closes the wait. It reads that run only, not its child runs.
- `state` reads the entity projection, so it usually replays nothing. A
  snapshot in the payload store, or one past the side-effect cap, has no
  readable state in the row. `state` then replays the live run, as the query
  route does. It returns `None` before the first op commits, after a delete,
  and after an erasure.
- A lookup by agent id reads each physical database once. A first send goes
  to the shard that the router picks for the id.
- A shard rebalance moves a run and keeps its execution id. A sharded target
  follows the forwarding chain for each call by execution id. A lookup by
  agent id skips the `MIGRATED` seal and the `MIGRATING` copy, and so does
  `LedgerSpend`, so a moved run counts once.
- A steer or an interrupt that races a continue-as-new resolves the
  successor run and goes again.

To start a run without the module, start the name `agent_loop` with an
`AgentTask` as input. To decide on a gated call, send a signal to the run,
with a serialised `Approval` as the payload. In app code, `postgres::decide`
sends it. Over the management API, post it to the `approval` answer route
(section 5). The generic signal route refuses the name. Read the signal name from the wait: the
deadline timer of the wait is `__signal_timeout:<seq>:<signal name>`. On
SQLite, `RunState::WaitingSignal` holds the name. For a run with no
delegation, `approval::approval_signal(round, position, call_id)` also builds
it from the recorded `ModelTurn`. In such a run, `round` is the step of the
run. An inline delegation makes `round` count the tool rounds of the whole
inline tree. A worker with
no harness fails the call as `AgentHarnessMissing`, which is not retryable.

A worker with a payload cap other than the default must say so. Set
`AgentTask::max_request_bytes` to its activity-input cap, and
`AgentHarness::max_result_bytes` to its activity-result cap. A cap of zero
means no cap, as in the engine.

A worker with a payload store offloads an input or a result over the store
threshold. The engine then skips its cap for that value. The adapter does not
see the store, so it still applies its own caps. Set both caps to zero for such
a worker. Otherwise the adapter ends a run that the store could carry.

## 4. Build the harness

`AgentHarness` holds the parts that do real work:

- `new(model)` — any `AgentModel`. Implement its one `chat` method for your
  provider, or bridge a framework you already use. The `anthropic` feature
  ships `ClaudeModel`. See [The Claude model](#the-claude-model). The
  `openai` feature ships `OpenAiModel` for any OpenAI-compatible server. See
  [An OpenAI-compatible model](#an-openai-compatible-model).
- `tool(tool)` / `tools(iter)` — any `Tool`. `FnTool` wraps an async
  function.
- `policy(policy)` — any `ToolPolicy`. The default is `AllowAll`.
  `ToolRules` gives per-tool and per-effect rules.
- `temperature(t)` — the sampling temperature of each call.
- `tool_output_limit(chars)` — the cap on one tool result and on one
  delegation answer. The default is 8 000 characters. `Peer::answer_limit`
  overrides it for one peer.
- `max_result_bytes(bytes)` — the activity-result cap of the workers. A
  larger tool result is cut to fit it. A model reply that does not fit ends
  the run as `reply_too_large`. The default is the engine default. Zero is
  no cap.
- `model_timeout(d)` — the time budget of one model call. The default is
  13 minutes. With the policy, cache and ledger budgets, it stays below the
  15-minute `start_to_close`. A call over it is a
  retryable failure.
- `tool_timeout(d)` — the time budget of one tool call. The default is
  9 minutes, below the 10-minute `start_to_close`. A call over it is an
  error result that the model reads. The deadline of the attempt, less the
  one-minute `SAVE_RESERVE`, can end the call sooner (issue #3018). A
  timed-out call that is not confined, and is not a trusted read, is an
  unknown outcome: the model reads `outcome_unknown`.
- `policy_timeout(d)` — the time budget of the policy for all calls of one
  turn. The default is one minute. A call with no decision when the budget
  ends is denied, and the decision is recorded.
- `hook_timeout(d)` — the time budget of one memory read, delivery or
  precheck. The default is 30 seconds.
- `cache_timeout(d)` — the time budget of one response-cache call. The
  default is 5 seconds.
- `budget_timeout(d)` — the time budget of the LLM budget check of one
  turn (issue #1997). The default is 10 seconds. A check over it is a
  retryable failure, before the model call.
- `memory(store)` — the `MemoryStore` for runs with a memory scope.
- `delivery(delivery)` — where reports go. The default is `LogDelivery`.
- `precheck(precheck)` — the cheap check that can skip a heartbeat tick.
- `response_cache(cache)` — serve an identical model call across runs.
  Section 11 explains it.

The names `memory` and `schedule_followup` belong to the built-in tools.
When a built-in is active, it hides an app tool with the same name. With a
memory store installed, `memory` is always reserved, even in a run that gets
no memory tool. In a run with a mandate, `delegate` is reserved too. See
[agent mesh](agent-mesh.md).

A tool error is cut to fit the result cap too, so a huge error message
cannot fail the run.

### The Claude model

The `anthropic` feature adds the `anthropic` module. It is off by default,
so the crate without it has no HTTP client. The module has three layers:

| Layer | Holds |
|---|---|
| `anthropic::wire` | The API version, the default model, the settings of each model, the error table, the usage counters and the prices. It does no I/O. |
| `anthropic::Client` | One POST of a request body. It reads the body under a cap and refuses bytes that are not UTF-8. |
| `anthropic::ClaudeModel` | The `AgentModel`. `chat` sends one request. `chat_stream` streams it over Server-Sent Events. |

`ClaudeModel::new(key)` refuses a blank key, and a key that an HTTP header
cannot carry. The client follows no redirect, because a redirect keeps the
key header. It refuses a stream line that is not UTF-8, as it refuses such a
body. The default model is `claude-opus-5-5`. Only that model gets
adaptive thinking, effort `high` and the server-side refusal fallback.
Another model gets the API defaults. `fallbacks(false)` turns the fallback
off.

A status maps to an `ErrorKind` as the Anthropic SDKs retry it:

| Status | Kind | Retry |
|---|---|---|
| `429` | `RateLimited` | Yes |
| `408`, `409`, `500` to `599` (`529` is an overload) | `Unavailable` | Yes |
| `401`, `403` | `Authentication` | No |
| `413` | `Budget` | No |
| Any other, such as `400` | `Provider` | No |

A thinking block has no place in a `ChatMessage`, and the API wants it back
in a tool loop. So the model keeps each raw assistant turn by a hash key.
`turn_store(store)` adds a durable `TurnStore`, so a restarted process can
replay the turns. With a store, the memory copy keeps the newest 4096 turns.
With no store, it is the only copy, so it keeps every turn. A long-lived
worker should set a store. Each call of `model(name)` starts an empty memory
copy.

An app with its own transcript format can use `Client` and `wire` alone.
`examples/claude-agent-daemon` does that.

### An OpenAI-compatible model

The `openai` feature adds the `openai` module. Its `OpenAiModel` speaks the
Chat Completions API at a base URL that the app sets. So one model reaches
many servers:

| Server | Base URL |
|---|---|
| OpenAI | `openai::OPENAI_BASE_URL` |
| OpenRouter | `openai::OPENROUTER_BASE_URL` |
| Ollama | `openai::OLLAMA_BASE_URL` |
| vLLM, LM Studio, a LiteLLM proxy | The `/v1` URL of the server |

- `OpenAiModel::new(base_url, model)` takes no key, as a local server
  needs. `api_key(key)` sends `Authorization: Bearer`. A key for a plain
  `http` URL is refused, unless the host is a loopback name or address.
- `with_env_key(base_url, model)` reads the key variable of a known host:
  `OPENAI_API_KEY` for OpenAI, `OPENROUTER_API_KEY` for OpenRouter. Another
  host gets no key, so a key of one provider never reaches another.
  `with_key_from(base_url, model, var)` names the variable.
- `header(name, value)` adds a header, such as the `HTTP-Referer` and
  `X-Title` of OpenRouter. The headers that the client sets are refused:
  the key, the body type and the framing.
- `model_id()` is `{model}@{host}{path}`, so two endpoints do not share cache
  entries. `id(name)` sets another id.
- `price(Price)` prices each call. The default is unpriced, because each
  provider has its own rates. A local server costs nothing.
- The output cap goes as `max_completion_tokens` to the OpenAI host, as its
  current models need, and as `max_tokens` to another server.
  `max_completion_tokens(on)` sets the field. The OpenAI reasoning models
  also refuse a `temperature` other than 1. `seed(false)` stops the draw number going
  as `seed`. `stream_usage(false)` stops the usage request on a stream, for
  a server that refuses `stream_options`.

Each tool call goes back as a JSON string of its arguments. A string that
is not JSON is a `Decode` error, so no tool runs on a value that the model
did not send. A stream needs a finish reason, and the end marker or the
usage. One that breaks off is a `Transport` error, so the retry asks again.
A `2xx` body with an `error` object is the error of its code. OpenRouter
sends such a body. A turn cut at the output cap keeps its text and drops a
call whose arguments it cut. A call with no id gets one made from the
response, so two turns never share a call id. A context overflow is a
`Budget` error.

The base URL is the path only. A user, a password, a query or a fragment
is refused, because each would go into each log line. Use the `/v1`
endpoint of Azure OpenAI, which needs no query.

Limits. The model sends no reasoning back: a model that needs its
`reasoning_details` in a tool loop, such as Gemini 3 behind OpenRouter, is
not supported yet. Each system message goes where it stands, and some
chat templates refuse a second one. The Mistral API wants call ids of nine
characters, which a made id is not.

Both models use the shared `provider` module. It holds the transport, the
error type, the body cap, the status table above, the Server-Sent Events
framing and `Price`. A fix there reaches both models.

### The cost ledger

Each model turn writes one row to the
[agent cost ledger](llm-cost-ledger.md) (issue #1996). The row holds the
model id, the tokens, the cost and the call latency. It is outside the
encrypted turn output, so the usage report can sum it per tenant. Two
`AgentModel` methods fill it in:

- `model_id()` — the model id, which the response cache also keys on. The
  default is `None`. The ledger stores the id in clear, so do not put PII
  in it. It takes a token of ASCII letters, digits and `._:/@+~-`, and
  records `None` or any other id as `"unknown"`.
- `cost_usd_micros(usage)` — the cost of one call, in millionths of a US
  dollar. The default is `None`, which counts the call as unpriced.

`ClaudeModel` fills in both. Its id is the model, with `+effort:high` and
`+fallbacks:default` on the default model. Its price comes from
`anthropic::price`, which holds the first-party rates of the Claude 5
models by exact name. A cache read and a cache write each have their own
rate. A cache write uses the five-minute rate. An alias or an unknown model
is unpriced. A turn that a refusal fallback answers is priced at the rates of
the configured model.

A response cache hit calls no model and spends no tokens, so it writes no
ledger row.

The SQLite backend writes the same rows (issue #2275). `sqlite::register`
registers the model turn with `register_activity_with_ledger`, so the turn
returns its call with its output. The runtime writes the row in the
transaction that appends the turn, as Postgres does. A crash before that
commit writes no row, so a resumed run counts each turn once. Read the rows
with `SqliteRuntime::llm_ledger(exec)`, or `llm_ledger_between` for a time
window.

`AgentTask` sets the run. Its bounds are `max_steps` (default 8, per
segment), `max_total_tokens` (per run), `max_output_tokens`,
`approval_timeout` (default one hour, rounded up to whole seconds) and
`max_request_bytes` (the default is the engine default; zero is no cap). Its
content is `input`,
`system`, `history` and `session`. `tenant` scopes the response cache.
Section 10 explains the always-on settings: `deliver`, `memory`,
`followups`, `loop_guard`, `read_only`, `unattended` and
`unattended_memory_writes`.

The loop drops a system message inside `history`. Only `system` reaches
the model as the prompt.

## 5. Approvals

A call that the policy answers with `RequireApproval` waits on one signal.
The name is `tool_approval:<round>:<position>:<call_id>`. `round` counts the
tool rounds of the whole run tree. With no delegation, it is the step of the
run.
`approval::approval_call_id` reads the call id back from a name.

| Decision | Effect |
|---|---|
| `Approval::Approve` | The call runs as the model asked. |
| `Approval::Edit { arguments }` | The call runs with the reviewer's arguments. |
| `Approval::Reject { reason }` | The call does not run. The model reads the reason. |
| No decision before the deadline | The call does not run. The model reads that no approval arrived. |
| A payload that is not an `Approval` | The call does not run. The model reads that the decision was not readable. The run goes on. |

### Send a decision (issue #2972)

The name is under the reserved prefix `tool_approval:`. Only these paths
send a decision:

| From | How |
|---|---|
| App code | `sqlite::decide` or `postgres::decide`. Each sends the signal through the engine, with no route check. |
| The management API | `POST /workflows/{id}/agent-answers/approval/{signal_name}`, or the by-id form `POST /workflows/by-id/{workflow_name}/{workflow_id}/agent-answers/approval/{signal_name}`. The body is the `Approval`, such as `{"verdict":"approve"}`. |
| The CLI | `harvest agents answer <exec> approval <signal_name> --payload-json '{"verdict":"approve"}'` |
| Vantage | The "Answer agent wait" form on the workflow detail page, for an admin session |

Each generic signal ingress refuses a reserved name with `403` and the
error code `reserved_signal_namespace`. That covers the signal route, the
by-id signal route, signal-with-start, a batch `Signal` action, the Vantage
signal form, the MCP tool `signal_{wf}` and MCP Tasks, on both backends.
The refusal names the answer route, and writes one failed audit row.

- The answer route needs the answer grant: the `admin` scope, or a custom
  role that names the route. A `mutate` token gets `403`. An API token has
  only a scope, so a relay that uses a token needs an `admin` token. A relay
  that needs a narrow grant signs in through the role layer, for example
  with a session. [The upgrade note](upgrading/agent-answer-routes.md)
  shows a role.
- The route accepts a `tool_approval:` name only. Any other name gets `400`
  `answer_kind_mismatch`. A body that does not decode as an `Approval` gets
  `400` `undecodable_answer`, and no signal goes in.
- The route delivers the decoded `Approval`. Each request writes one
  `workflow.agent_answer` audit row with the actor and the signal name.
- An `Idempotency-Key` makes the answer exactly-once. The route stores it as
  `agent_answer:{len}:{signal_name}:{key}`, so no generic route can claim
  the key first.

An MCP Tasks client sees an approval wait as text, never as an elicitation.
The task reads `working`, and its status message names the answer route.

### The approval notice

Before the wait, the call sends one notice to the harness delivery:
`Delivery::notify_approval`. A chat app shows "Approve this?" with it, and
needs no poll. The send is the activity `agent_approval_notice`.

| Field | Content |
|---|---|
| `call.run_id` | The run id that tools see |
| `call.execution_id` | The run that waits. Pass it to `decide`. |
| `call.agent_id` | The durable agent, or `None` |
| `call.session_id` | The session of the run, or `None` |
| `call.signal` | The signal name. Pass it to `decide`. |
| `call.tool` | The tool name |
| `call.reason` | Why the policy asks. Over 256 bytes, a cut text. |
| `call.arguments` | The arguments. Over the tool result cap, a cut JSON string. |
| `call.arguments_truncated` | `true` when the arguments were cut |
| `call.timeout_secs` | The time of the wait |
| `deadline` | The worker clock plus the timeout. The wait ends at this time or a little later. Clock skew between the worker and the engine can move it. |

```rust
use autumn_harvest_agent::delivery::{ApprovalNotice, Delivery, Report};
use autumn_harvest_agent::{AgentError, BoxFuture};

#[derive(Debug)]
struct Chat;

impl Delivery for Chat {
    fn deliver<'a>(&'a self, _report: &'a Report) -> BoxFuture<'a, Result<(), AgentError>> {
        Box::pin(async { Ok(()) })
    }

    fn notify_approval<'a>(
        &'a self,
        notice: &'a ApprovalNotice,
    ) -> BoxFuture<'a, Result<(), AgentError>> {
        // Send "Approve `tool`?" to the chat. Keep `key()` to drop a repeat.
        let _ = (notice.key(), &notice.call.tool, notice.deadline);
        Box::pin(async { Ok(()) })
    }
}
```

- The result is recorded. A restart during the wait sends no second notice.
- A retry of the activity can send the notice again. It keeps the key
  `ApprovalNotice::key`, `<run id>:<execution id>:<signal>`. Dedupe on it.
  A reset or a fork starts a new execution, so its notice has a new key.
- A failed notice never fails the run and never releases the call. The
  call still waits for a decision or its deadline.
- The default writes the names to the `tracing` log. It never logs the
  arguments or the reason.
- A notice is never withdrawn. An interrupt, a deadline or a reset can end
  the wait first. A decision for an ended wait changes nothing.
- A probe sends no notice. An evaluation stubs it (section 12). An
  evaluation sends again an approval for a wait that its notice opened.
- A run that parked before this release replays with no notice. The patch
  `agent_approval_notice` gates it.

Each name belongs to one wait. A decision that arrives after its deadline
stays unread in history. It never releases a later call, even when the model
reuses a call id. Send each decision once: a second one changes nothing, but
a strict replay check can report it.

A signal payload is capped at 256 KiB, so keep edited arguments under that
size. The policy does not check edited arguments again. Whoever can send a
decision to the run can therefore run a gated tool with any arguments. Over
the management API, that is a caller with the answer grant. Give it only to
the callers that may run the tool. App code that calls `decide`, and a
workflow that signals the run, are not checked. Guard them as you guard the
tool.

### Act for an end user (issue #2954)

A run can act for one end user. Set `AgentTask::principal`, or
`AgentOp::acting_for` on the message of a durable agent. Each call sees it
in `ToolContext::principal`. A delegated child keeps it. A heartbeat, a
follow-up and a peer message act for nobody. A steer joins a running op
only when both act for the same end user. Any other steer runs as its own
op.

A tool that needs a connected account of the user returns
`AgentError::authorization_required`. The call then waits for the user, as
a gated call waits for a reviewer. [ADR 0022](adr/0022-end-user-authorization.md)
gives the reasons.

```rust
use autumn_harvest_agent::{AgentError, AuthorizationRequest, FnTool, ToolContext};
use serde_json::{Value, json};

let issues = FnTool::with_context(
    "github_issues",
    "List the GitHub issues of the user.",
    json!({"type": "object"}),
    |_input: Value, ctx: ToolContext| async move {
        let user = ctx.principal.as_ref().map(|p| p.end_user_id.as_str().to_owned());
        // Read the grant of `user`. With no connection, ask for one.
        let connected = user.is_some() && ctx.authorization_waits > 0;
        if !connected {
            return Err(AgentError::authorization_required(
                AuthorizationRequest::new("github")
                    .connect_url("https://app.example/connect?integration=github")
                    .reason("connect GitHub to list your issues"),
            ));
        }
        Ok(json!({"issues": []}))
    },
);
# let _ = issues;
```

| Step | Effect |
|---|---|
| The tool asks | The call sends one `AuthorizationNotice`, then waits on `tool_authorization:<round>:<position>:<wait>:<call_id>`. |
| `AuthorizationAnswer::Connected` | The same call runs again, with the same idempotency key. `ToolContext::authorization_waits` is one more. |
| `AuthorizationAnswer::Declined { reason }` | The call does not run again. The model reads the link and the reason. |
| No answer before `authorization_timeout_secs` | The call does not run again. The model reads the link. |
| An interrupt of a durable agent | The call does not run again. The op ends as for an approval wait. |
| A payload that is not an `AuthorizationAnswer` | The call does not run again. The run goes on. |
| A probe or an unattended run | The call never parks. The model reads the link at once. |
| The tool asks after 3 waits | The call does not run again (`MAX_AUTHORIZATION_WAITS`). |

`Delivery::notify_authorization` gets the notice. `notice.wait` holds the
run id, the execution id, the agent id, the session id, the principal, the
signal, the tool, the request and the timeout. Show
`notice.wait.request.connect_url` to the end user of
`notice.wait.principal` only. After the user connects the account, send the
answer with `sqlite::authorize` or `postgres::authorize`. Over the
management API, post it to
`POST /workflows/{id}/agent-answers/authorization/{signal_name}`, or to its
by-id form, with a body such as `{"outcome":"connected"}`. The CLI command
is `harvest agents answer <exec> authorization <signal_name>`. The name is
under the reserved prefix `tool_authorization:`, so each generic signal
ingress refuses it with `403`. The rules of
[Send a decision](#send-a-decision-issue-2972) apply. The notice follows
the rules of the approval notice: dedupe on `AuthorizationNotice::key`, and
a failed notice never ends the wait. The default only logs the names.

The app can also find the open waits itself (issue #2965). It needs them
when a notice is lost, or when the user connects from another place, such
as a San Mateo connection webhook:

| Read | What it returns |
| --- | --- |
| `postgres::pending_authorizations(&pg, exec)`, `sqlite::pending_authorizations(&rt, exec)` | The open connect waits of one run, oldest first. |
| `postgres::waiting_authorizations(&pg, &end_user)`, `sqlite::waiting_authorizations(&rt, &end_user)` | The open connect waits of one end user, over every running agent run. |
| `postgres::run_state(&pg, exec)` | `WaitingSignal` with the connect signal, when the run has no open approval wait. |

Each `PendingAuthorization` holds the execution id, the signal and the
notice. Answer each wait with `authorize`:

```rust,no_run
# use autumn_harvest_agent::{AuthorizationAnswer, EndUserId, postgres};
# async fn example(pg: &postgres::PostgresAgents) -> autumn_harvest::error::HarvestResult<()> {
let user = EndUserId::new("u-42");
for wait in postgres::waiting_authorizations(pg, &user).await? {
    if wait.integration() == Some("github") {
        postgres::authorize(pg, wait.execution_id, &wait.signal, &AuthorizationAnswer::Connected)
            .await?;
    }
}
# Ok(())
# }
```

A run that parks sets the search attribute `agent_authorization`, so the
cross-run read lists only those runs. The history decides which waits are
still open. A wait whose notice was over the activity input cap names no
end user, so only `pending_authorizations` shows it, and only for a run that
is not live. A live wait with no notice shows only as the agent status
`waiting_authorization`.

The resume never skips the check of the tool, because the tool runs again
and reads the credential again. The request goes into history, so put no
token in the link. The connect page signs the user in and checks that the
user is the principal of the run. San Mateo ADR 0016 describes that page
for a grant. A run that parked before this release replays as it ran. The
patch `agent_tool_authorization` gates the wait.

### Cancellation and deadline of a tool call (issue #2913)

On the engine path, the tool-call activity hands its tool the cancellation
and the deadline of its attempt:

- `ToolContext::cancel` fires when the activity is cancelled or its run is
  terminated. A tool that runs for long stops on it.
- `ToolContext::deadline` is the end of the attempt less
  `harness::SAVE_RESERVE`, or sooner by the tool time budget (issue
  #3018). `ToolContext::time_left` reads the time left.

`SandboxTool` passes both to the sandbox runtime, as the engine sandbox
activity does. A cancelled run stops with its cleanup grace. A run that
cannot finish before the deadline is refused before it starts.

On the SQLite backend, `sqlite::register` puts the harness in the shared
state of the runtime, and the runtime runs the `#[activity]` body of the
tool call with a context (issue #3020). The deadline is the
`start_to_close` of `agent_tool_call` from the claim. A runtime whose
shared state the app holds runs the call in a closure with no activity
context instead. There the token of the activity never fires. The call
takes the same bound as its deadline, counted from the start of the body,
because SQLite checks that bound after the body ends.

### The in-activity timeout of a tool call (issue #3018)

The harness keeps the call inside `start_to_close`, so a slow tool never
fails the run:

- The open of the workspace and the execute end at the deadline of the
  attempt less `SAVE_RESERVE`, one minute. A deadline shorter than four
  reserves keeps a quarter of the time left instead.
- The save ends five seconds before the deadline. A store that does not
  answer is a failed save. A confined tool runs again. Any other tool
  returns its output with the not-saved note (issue #3019).
- At the end of its budget the call gets its own cancellation on
  `ToolContext::cancel`. It then gets a grace of at most 10 seconds to stop,
  and the harness drops it. A result inside the grace is dropped as well.
- The call ends as an outcome, not as an activity error, so Harvest never
  runs it again. A confined tool or a trusted read is `NoEffect`, and its
  head does not move. Any other tool is `Unknown` with the cause `timeout`.
  The model reads
  `{"error":"outcome_unknown","detail":"<tool> may have taken effect. Do not call it again for this."}`.

This applies in every mode. A run that does not opt in records the kind
on the timed-out outcome too, because a fault changes the outcome anyway.
The model can still call the tool again under a new call id. Only the
`Enforce` pending gate of a later step asks before that call.

### A re-dispatch of a tool call (issue #3020)

A crash, an orphan reclaim, a lease giveback or a DLQ redrive can start a
tool call again. `agent_tool_call` passes `ActivityContext::earlier_starts`
to `AgentHarness::tool_call_with_starts`. A call with an earlier start
runs only when a repeat is safe:

- the tool is confined, such as the microVM sandbox with no network;
- the tool is a trusted read, a `ReadOnly` built-in on the fixed list; or
- the tool declares `idempotent()`.

Any other call does not run, because its earlier start may have acted. It
is `Unknown` with the cause `rerun`, and the model reads the
`outcome_unknown` text above. The guard runs after the harness checks and
before the open of the workspace. This applies in every mode. A harness
check that refuses a call with an earlier start gives the same outcome,
unless the tool is confined or a trusted read. The earlier start may have
acted on a worker with another build.

`ToolContext::attempt` is `earlier_starts + 1`. A tool that runs again
reads 2 or more, and can look up its earlier effect by its key. A run after
a connect wait is a new activity, so it reads 1.

An app that relied on at-least-once tool runs sets
`AgentHarness::rerun_in_doubt(true)`. The guard then stays off, and a write
can run twice.

### What the model reads after a fault (phase 2)

A fault never fails the run, and Harvest never runs the call again on its
own. The call ends as an outcome, in every mode, and the model reads one
result per call id:

| Fault | Kind | The model reads |
|---|---|---|
| A timeout of a tool that is neither confined nor a trusted read (issue #3018) | `unknown`, cause `timeout` | the `outcome_unknown` text of [the in-activity timeout](#the-in-activity-timeout-of-a-tool-call-issue-3018) |
| A timeout of a confined tool or a trusted read | `no_effect` | "the tool did not finish within" its budget |
| A re-dispatch that the guard refuses (issue #3020) | `unknown`, cause `rerun` | the same `outcome_unknown` text |
| A failed save after the tool ran (issue #3019) | `effect` | the tool output, led by `harness::NOT_SAVED_NOTE`: "[workspace] The file changes of this call were not saved; the workspace is as before the call." |
| An interrupt of a started `interruptible` call (issue #3027) | `unknown`, cause `interrupted` | "the call was cancelled: a person interrupted this op" |

`reversibility::OUTCOME_UNKNOWN` holds the error code `outcome_unknown`.
Under `Enforce` the reconcile below can replace the text of a call in
doubt. An interrupted call runs no reconcile.

### The reconcile of an unknown outcome (issue #3023)

Under `Enforce`, a run that passed the `agent_reversibility_unknown` patch
asks the tool whether a call in doubt landed. A call whose outcome is
`Unknown` and reconcilable runs the activity `agent_tool_reconcile` inline,
in the slot of the call. Under `Off` and `Shadow` no reconcile runs.

- The activity repeats the harness checks: the mandate, the tool name, the
  probe effects, the read-only rule, the effect set, the labels and the
  bound. A failed check and a tool whose `reconciles()` is false leave the
  call unresolved, and the tool is not asked.
- It calls `Tool::reconcile` with the key of the call and
  `ToolContext::attempt` equal to the recorded attempt plus one. The
  reconcile gets no workspace. From phase 3 on it gets the recorded
  capture of the call, if it has one (issue #3042).
- Its attributes are `start_to_close` 2 minutes, `schedule_to_close` 10
  minutes and an exponential retry. A retryable `ErrorKind`, and a
  reconcile past its budget, are retryable activity errors.
  `schedule_to_close` ends the retries, also while no worker runs.
- An activity error, a timeout, an input over the caps, an undecodable
  result and a kind other than `effect` or `no_effect` leave the call
  unresolved. None of them fails the run.

The model reads one result per call id:

| Reconcile | Kind | The model reads |
|---|---|---|
| `Landed` | `Effect` | the output of the reconcile, cut like any result; no head moves |
| `NotLanded` | `NoEffect` | `{"error":"the call did not take effect (confirmed by a readback); you may call it again"}` |
| `Unknowable`, an error, or not reconcilable | `Unknown` | `{"error":"outcome_unknown","detail":"<tool> may have taken effect. Do not call it again for this. A person must confirm. The next <tool> call needs approval."}` |

An outcome whose kind the workflow derived, because the activity recorded
none, keeps its text. A derived `Unknown` is never reconcilable.

### The pending gate (issue #3024)

Under `Enforce`, in a run that passed the patch, a call whose outcome stays
`Unknown` gates the next call of the same tool. The model can call a
timed-out tool again under a new call id, with other arguments. That call
then needs a person. The gate keys on the tool name only.

- Each unresolved call keeps one entry under its tool, at most 4 per tool.
  A fifth sets a sticky overflow flag instead.
- Each entry has its own signal, `reconcile_signal(round, position,
  call_id)`, which gives `tool_reconcile:{round}:{position}:{call_id}`.
  The notice of the gated call names it in its reason.
- Answer it with a `ReconcileAnswer`, such as
  `{"verdict": "landed", "answered_by": "ops"}`. The verdict is `landed`,
  `not_landed` or `clear_all`.
- Before it decides the next call of the tool, the workflow drains the
  signal of each entry. `landed` and `not_landed` lift their own entry. An
  unreadable payload or an unknown verdict lifts nothing.
- `clear_all` lifts each entry of the tool and the overflow flag. Send it
  on any entry signal, or on the signal that the overflow reason names.
  Only `clear_all` lifts the overflow flag.
- A person applies no fence. So after `not_landed` or `clear_all`, the next
  call of the tool still asks once. The model never reads `NoEffect` for
  the call in doubt.
- When an entry remains, a Deny stays a Deny, and an Allow or an Ask asks.
  A probe refuses the call at once.
- An approval releases one call. It never lifts an entry. It clears only
  the ask-once state.
- An interrupted `interruptible` call adds an entry too, with the cause
  `interrupted` (issue #3027). The workflow runs no reconcile for it.
- A durable agent keeps the pending state of each tool in
  `AgentState.unresolved` (issue #3025). It crosses ops and
  continue-as-new, and no control op clears it. Only an op under `Enforce`
  that passed the patch reads or changes it.
- While the pending map holds a tool, the run carries the search attribute
  `agent_unknown_outcome` (`UNKNOWN_OUTCOME_ATTR`, issue #3026). A list
  query by it finds each run that waits for an answer, on both backends.
  The key goes when the map is empty. An overflow flag keeps it until
  `clear_all`, and an ask-once state keeps it until the next approval. A
  durable agent sets it again at each op, so it crosses continue-as-new.
  Do not roll a worker back below phase 2 while a run carries it: an older
  worker drops `AgentState.unresolved`, and the gate lifts with no answer.
  The [upgrade guide](upgrading/agent-unknown-outcome.md#no-rollback-below-phase-2-while-agent_unknown_outcome-is-set)
  says how to clear each run first.
- Under `Shadow`, in a run that passed the patch, the workflow folds a
  shadow pending set (issue #3028). It never gates, drains no signal and
  is not stored, so each run and each op starts it empty. It only feeds
  the `pending_gates` count, which shows how often `Enforce` would ask.

`tool_reconcile:` is a reserved prefix, so no generic signal ingress
delivers it. The `reconcile` answer route delivers it under the answer grant
(issue #3029), on Postgres and on SQLite. The route sets `answered_by` to
its audit actor. An embedder can still send the answer through the engine,
and then sets `answered_by` itself.

```sh
harvest agents answer "$EXEC" reconcile tool_reconcile:3:0:call_1 \
  --payload-json '{"verdict":"landed"}'
```

Build a context with `ToolContext::new`, and set the other fields after it.
A struct literal breaks each time a field is added.

### Undo a call of a live run (issue #3045)

An `Enforce` run that passed the phase 3 patch can undo a call while it is
live. A `Shadow` run reads no undo signal (issue #3052). The
signal is `reversibility::undo_signal(round, position, call_id)`, which
gives `tool_undo:<round>:<position>:<call_id>`. The round and the position
place the call in the run tree, as for an approval. The payload is an
`UndoRequest`. Section 29 holds what the run then does.

`tool_undo:` is a reserved prefix, so no generic signal ingress delivers it.
Only these paths send an undo:

| From | How |
|---|---|
| App code | The engine signal call, such as `signal_by_workflow_id` of the SQLite handle. The embedder sets `requested_by` itself. |
| The management API | `POST /workflows/{id}/agent-answers/undo/{signal_name}`, or the by-id form `POST /workflows/by-id/{workflow_name}/{workflow_id}/agent-answers/undo/{signal_name}`. The body is the `UndoRequest`, such as `{}`. |
| The CLI | `harvest agents answer <exec> undo <signal_name> --payload-json '{}'` |
| Vantage | The "Undo call" button of the "Answer agent wait" form, for an admin session |

- The `undo` route needs the answer grant, as the other answer routes do.
  It serves Postgres and SQLite.
- The route sets `requested_by` to its audit actor, over any value that
  the client sent. The run keeps the actor in its history. The note that
  the model reads never names it.
- The route accepts a `tool_undo:` name only. An `undo_request:` name gets
  `400` `answer_kind_mismatch` here and on the `authorization` route. Only
  the post-terminal route of issue #3049 sends that prefix.
- A body that does not decode as an `UndoRequest` gets `400`
  `undecodable_answer`, and no signal goes in.

```sh
harvest agents answer --by-id agent support/ada undo tool_undo:3:0:call_1 \
  --payload-json '{}'
```

### Undo calls of a terminal run tree (issue #3049)

After the root of a run tree ends, the workflow `agent_compensation` undoes
its calls. Section 29 holds what that run does. The workflow type and the
`undo_request:` prefix are reserved, so no generic start or signal route
reaches the run. Only these paths start it:

| From | How |
|---|---|
| App code | `postgres::undo_tree(pg, root, &request)` or `sqlite::undo_tree(rt, root, &request)`. The embedder sets `requested_by` itself. |
| The management API | `POST /workflows/{id}/agent-compensation`. The id is the root execution. The body is a `TreeUndoRequest`. |

- The route needs the answer grant: the admin scope, or a custom role that
  names `audit::AGENT_COMPENSATION_ROUTE`. A `mutate` token and the
  `harvest-operator` role get `403`. It serves Postgres and SQLite.
- The route calls signal-with-start with `AllowDuplicate`, the business id
  `compensation_workflow_id(root)` and the signal `undo_request:tree`. A
  request attaches to the run in flight with `200`. A request after its
  close starts a fresh run with `201`.
- The route sets `requested_by` to its audit actor, over any value that
  the client sent. Each request writes one `workflow.agent_answer` audit
  row, a refusal included.
- The id must name a stored root: a run with no parent. A child run gets
  `400` `not_root`, because a second compensation run of one tree could
  compensate a token twice. An unknown id gets `404`.
- A body that does not decode gets `400` `undecodable_answer`. A body that
  names no call, more than 1,024 calls, or a call with a bad execution id
  or call id gets `400` `invalid_undo_request`. Nothing starts.
- The route does not check that the root ended. The run records
  `root_running` for a root that still runs, and its tokens stay open.
- The route takes no idempotency key. The run folds every recorded status
  of the tree, so a repeated request never compensates a token twice.

```sh
curl -X POST "$HARVEST/workflows/$ROOT/agent-compensation" \
  -H "Authorization: Bearer $ADMIN_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"calls":[{"exec":"'"$ROOT"'","step":3,"call_id":"call_1"}]}'
```

## 6. What a crash costs

| In flight at the crash | On resume |
|---|---|
| Nothing | Nothing runs again. |
| A model call | That one call is sent again. Providers take no idempotency key. |
| A tool call | That one call starts again. It runs only when its tool is confined, a trusted read or idempotent, and reads `ToolContext::attempt` 2. Any other call reads `outcome_unknown` (issue #3020). Use `ToolContext::run_id`, `step` and `call_id` as an idempotency key. |
| An approval wait | The wait resumes. Its deadline is durable. |

The tool-call row rests on `ActivityContext::earlier_starts`, the number
of earlier starts of the activity whose body may have run. It is at least
`attempt - 1`:

- On Postgres it also counts the starts before a DLQ redrive, read from
  the history of the run.
- On SQLite it adds the reclaims of the task, so a crash or a dropped drive
  counts too.

The same guard covers an orphan reclaim, a lease giveback and a DLQ redrive,
on both backends and in every mode.
[A re-dispatch of a tool call](#a-re-dispatch-of-a-tool-call-issue-3020)
gives the rule. A call with an earlier start reads `ToolContext::attempt`
as `earlier_starts + 1`. A call that the guard refuses reads
`outcome_unknown`. `AgentHarness::rerun_in_doubt` turns the guard off for an
app that needs at-least-once runs. Then a write can run twice.

A crash inside `agent_tool_reconcile` runs that reconcile again. The
reconcile only looks up the call by its key, so `Tool::reconcile` must be
safe to repeat.

The tests of `tests/crash_resume.rs` prove the model-call and tool-call rows.
Each one runs its own binary as a child, which calls `abort` in the middle of
the loop. The parent opens the same database and finishes the run. A log that
both processes write shows what ran in each process.

- `crash_mid_loop_resumes_without_rerunning_completed_calls` aborts inside the
  second tool call, under `rerun_in_doubt(true)`. In the parent, only that
  tool call and the last model call run.
- `a_write_cut_off_by_a_crash_does_not_run_again` aborts inside a plain
  write. In the parent, only the last model call runs, and the model reads
  `outcome_unknown`. `an_idempotent_write_runs_again_at_attempt_two` runs the
  call again.
- `crash_inside_a_model_call_resends_only_that_call` aborts inside the second
  model call. In the parent, only that model call and what follows it run.

The policy runs inside the model-turn activity. Its decision is part of the
recorded reply, so replay never asks the policy again.

## 7. How a run ends

A bound is a normal end, not an error. `AgentReport.stop` names it:

| `stop` | Meaning |
|---|---|
| `completed` | The model gave a final answer. |
| `output_capped` | The last turn hit the output cap. Its tool calls do not run. |
| `steps_exhausted` | The model asked for tools after `max_steps` rounds. |
| `tokens_exhausted` | The run spent more than `max_total_tokens`, follow-ups included. |
| `transcript_full` | The next request would exceed the request cap. The request is not sent. |
| `reply_too_large` | The model reply exceeds the result cap, even with its decision reasons cut. The activity drops the reply. |
| `budget_exceeded` | A run or tenant LLM budget refused the next model call. The call was not sent. See [LLM budgets](#llm-budgets-issue-1997). |
| `loop_detected` | The loop guard saw the same call, with the same result, too many times. |
| `failed` | The run failed. `AgentReport.error` holds the error. Only a fan-out child ends so, because a parent keeps its usage and labels (issue #2328). |
| `answer_rejected` | The answer check rejected more answers than its cap allows. `AgentReport.answer_rejections` holds each reason. See [Answer check](#21-answer-check-issue-2442). |

A turn that ends the run before its tool calls run is left out of
`AgentReport.messages`. Its text is not the answer either. A round that ends
the run as `transcript_full` stays in the transcript. Each call that did not
run, or whose result did not fit, gets an error result, so the transcript
shows what ran. The text of that turn is not the answer either.

A `transcript_full` transcript is too large for one request. Do not pass it
whole as the `history` of a new run. Summarise it, or keep its last turns.
A run with `AgentTask::context_reset` can reset before it reaches the cap. See
[Context reset](#context-reset-issue-2453).

Retries follow `ErrorKind::is_retryable`. `RateLimited`, `Transport` and
`Unavailable` retry with backoff, up to four attempts. So does a model call
over its time budget. Every other kind fails the model call at once. Your
`AgentModel` picks the kind, so map a provider timeout, 5xx or overload to
`Unavailable`. A tool call runs once, and a tool error is a result that the model
reads.

A tool that checks its input before it acts, and refuses it, returns
`AgentError::refused`. Its kind, `ErrorKind::Refused`, says that nothing
changed. It is not retryable. The built-in tools return it for an argument
error (issue #3012). Return `ErrorKind::Tool` from a call that may have
acted.

The run fails when a model call fails for good: a non-retryable kind, for
example a rejected API key, or four failed attempts.

### Payload caps (issue #2040)

A tool round measures the whole next request before it runs a call. The
request holds the transcript, the assistant turn and an answer for each call.
The round reserves a placeholder answer for each call. It replaces the
placeholder with the real result.

- When the placeholders exceed the request cap, no call runs. No result can
  reach the model, so no call with a side effect runs. The run ends as
  `transcript_full`.
- The round drops a result that exceeds the cap. The call ran. The calls
  after it do not run. The run ends as `transcript_full`.

The measure covers the result text and the flow state that this turn can
add. A delegation adds the labels and usage of its child, which the round
cannot know in advance. The loop measures the next request again before it
sends it. It ends the run as `transcript_full` if that request exceeds the
cap.

A task recorded before this rule measures the results alone, so a run in
flight replays as it ran. Such a task also reads a zero request cap as a limit
of zero bytes, as it did. `AgentTask::new` and `HeartbeatTask::new` turn the
new rule on. A recorded tick keeps the flag in `HeartbeatTask`.

The model-turn activity fits its reply to the result cap:

1. It cuts each decision reason to 256 bytes. It does this only when the
   turn exceeds the cap.
2. When the reply still exceeds the cap, the activity returns a turn with
   `oversized` set and no content. The run ends as `reply_too_large`. The
   activity logs a warning with the sizes.

The report keeps the usage of the paid call. The reply is not in
`AgentReport.messages`. A result cap of 256 bytes or more always holds the
`oversized` turn. A smaller cap can still fail the activity with
`PayloadTooLarge`.

A cap of zero is no cap, as in the engine. This holds for
`AgentTask::max_request_bytes` and `AgentHarness::max_result_bytes`, in every
check above.

### LLM budgets (issue #1997)

`max_total_tokens` bounds one run inside the workflow. A budget on the
Postgres engine also bounds a tenant across runs, and it can bound cost.

Each model turn checks the budget before the call. The budget sums the
[cost ledger](#the-cost-ledger) rows of the run and of its tenant. The cost
caps are in millionths of a US dollar, as `cost_usd_micros` is. An unpriced
call adds no cost, so only the token caps apply to it. Price the cache
counts in `cost_usd_micros` if your provider bills them at another rate.

The ledger writes the calls of a completed attempt only. A call in an
attempt that fails or times out is not counted, even when the provider
charges for it.

The budget counts `input_tokens` plus `output_tokens`. `input_tokens` must
count the whole prompt, cached tokens included. Some providers report the
cached tokens apart, so add them to `input_tokens` in your `AgentModel`.

A response cache hit calls no model. It spends no tokens and records no
row. The budget checks run only before a live model call (issue #2913). So
a spent run, tenant or mesh cap still lets a cache hit through. A cached
turn over the result cap falls back to the model, and that call is checked.

A failed spend read retries the turn, and uses one of its four attempts.
The turn calls no model before the check passes, so the retry pays nothing.

Declare the caps on `agent_loop`, and set the tenant on each task:

```rust
use autumn_harvest::builder::{BuiltHarvest, HarvestBuilder};
use autumn_harvest::quota::QuotaPolicy;
use autumn_harvest_agent::workflow::{activities, agent_loop_info};
use autumn_harvest_agent::{AgentHarness, AgentTask};

fn worker(harness: AgentHarness) -> BuiltHarvest {
    let budget = QuotaPolicy::new("tenant")
        .with_max_run_llm_tokens(200_000)
        .with_max_tenant_llm_cost_usd_micros(50_000_000) // 50 US dollars a day
        .with_tenant_llm_window_secs(86_400);
    HarvestBuilder::new()
        .workflows(vec![agent_loop_info().with_quota(budget)])
        .activities(activities())
        .state(harness)
        .build()
}

fn task() -> AgentTask {
    AgentTask::new("Summarise the ticket.").tenant("acme")
}
```

Register `agent_loop` with its policy on every worker that runs
`agent_model_turn`. The check reads the policy in its own process. A worker
without it does not enforce the budget, and logs one warning.

A spent cap refuses the next model turn. The adapter does not send the call,
and the run ends under `budget_exceeded`. Three limits apply:

- The cap is soft. The last turn that passes the check can pass the cap by
  its whole usage. Runs of one tenant at the same time can pass it
  together.
- A task with no `tenant` has no tenant budget. Its run caps still apply.
- The budget reads `AgentTask::tenant` as the task gives it. It does not
  read the verified tenant (#1977), as the response cache does.
- The SQLite backend accepts a workflow that declares `quota`. It reads
  the spend from its own ledger when it claims an activity.

## 8. History types

The adapter owns the payloads it records: `AgentTask`, `ModelTurnRequest`,
`ModelTurn`, `ToolCallRequest`, `ToolOutcome`, `AgentReport`,
`HeartbeatTask`, `HeartbeatReport`, `Report`, `ReportSource`,
`MemoryScope`, `Followups`, `LoopGuard`, `Mandate`, `Peer`,
`DelegationRecord`, `SkillText` and `SkillLookup`. They hold only types this crate
defines, so the crate owns their serde shape. Replay reads these payloads
back, so add a field only with `#[serde(default)]`. A new field of an
activity input also needs `skip_serializing_if` at its default, because a
strict replay compares each recorded input as it was written.

### 8a. Transcript deltas (issue #2264)

A model turn records only the messages that it adds. Its input names the
earlier window with a `PrefixRef`: a chained SHA-256 digest of the messages
and their count. The model-turn activity reads that window from the
`TranscriptStore` of the harness, adds the new messages, and keeps the
result for the next turn.

| Case | What happens |
|---|---|
| First turn of a run | The full form. The activity keeps the window. |
| A later turn | A delta on the window that the last turn sent. |
| A new segment or op | A delta when the window still starts with the last sent window. A trimmed transcript is sent in the full form. |
| The store misses | The turn fails with `TranscriptPrefixMissing` before any model call. The workflow sends it again in the full form. |

- The model reads the same window in both forms. The response cache key
  and provider prompt caching do not change.
- The request cap still measures the whole window, so the full form always
  fits.
- `AgentTask::new` turns the delta on. `transcript_delta(false)` turns it
  off. A task recorded before the change has no flag, so it replays as it
  ran.
- The default store is an `InMemoryTranscriptStore` with a 64 MiB bound. A
  restart empties it, so each run sends the full form once. Set a shared
  store with `AgentHarness::transcript_store` to hit on every worker.
- A read checks the digest of the window. A store that hands back a
  changed window is a miss, and the turn goes in the full form.
- A store holds transcript text outside history and outside the payload
  codecs. Each window keeps the run and the session of its turn
  (`WindowOwner`). A durable agent sets the session of each turn to its
  agent id. Its memory reset counts the windows with
  `TranscriptStore::count`, then calls `TranscriptStore::erase`. So
  `harvest agents erase` deletes each window of the agent. A store that
  does not implement both reports no count, and the app must clear it
  itself.
- `InMemoryTranscriptStore` erases in its own process only. With more
  than one worker, the other workers keep their windows until eviction or
  a restart. Use a durable store when an erase must reach every window.
- `stores::SqliteTranscriptStore` and `stores::PostgresTranscriptStore`
  are durable stores that every worker shares. Each keeps the newest 4
  windows of a run (`keep_per_run`). A read misses a window older than 7
  days (`max_age`). A later put deletes such windows, at most 64 at a
  time, so a store with no puts keeps them. A read or write error is a
  miss, and so is a call past the hook timeout. The turn then goes in the
  full form.
- A window that a delegated peer keeps is under the session of the peer.
  An erase of the sender does not reach it, as with the history of the
  peer.
- `TranscriptStore` is async. A store that implemented the earlier `get`
  and `put` returns a boxed future from each, and `put` takes a
  `WindowOwner`.

A 50-turn run with a 1 KB tool result each turn stores about 86% less
history (`a_50_turn_run_stores_at_least_80_percent_less_history`).

## 9. Limits

- **Each turn records its new messages.** A turn records a prefix
  reference and the messages that it adds (section 8a). History still
  grows with each turn, so a long session should continue as new with the
  report's `messages` as `history`.
- **Live text is a side channel.** An activity result is still one value.
  `AgentTask::stream` sends live text beside it, and nothing stores that
  text. See "Live tokens" in section 15.
- **Tool definitions are read at call time.** A deploy that changes the tool
  list changes only later turns. Recorded turns replay as they were.
- **A follow-up chain shares one workflow history.** Each segment adds to
  it. Keep `max_chain` low, or start a new run from the report.
- **A late reply or approval stays unread.** A durable agent never takes
  a promise or approval signal whose wait ended, and a checkpoint carries
  it to the next run. Such signals add bytes for the life of the agent.

## 10. Always-on agents

An always-on agent wakes on a schedule, books its own follow-ups, keeps
notes, and speaks only when something needs attention. Five primitives do
this. Each one maps onto an engine primitive, so a crash costs no more than
it does in a plain run.

| Primitive | Engine primitive | Turn it on |
|---|---|---|
| Heartbeat | Workflow `agent_heartbeat`: one tick per run | `heartbeat::schedule`, `postgres::start_heartbeat`, `sqlite::start_heartbeat` |
| Follow-up | A durable timer, then a new segment in the same workflow | `AgentTask::followups` |
| Delivery | Activity `agent_deliver` | `AgentTask::deliver`, `AgentHarness::delivery` |
| Approval notice | Activity `agent_approval_notice`, before each approval wait (section 5) | `Delivery::notify_approval` |
| Authorization notice | Activity `agent_authorization_notice`, before each connect wait (section 5) | `Delivery::notify_authorization` |
| Memory | Activity `agent_memory_snapshot`, once per segment | `AgentTask::memory`, `AgentHarness::memory` |
| Loop guard | A fingerprint of each recorded call, in the workflow | On by default: `AgentTask::loop_guard` |

```mermaid
flowchart LR
  S["engine schedule"] --> H["workflow agent_heartbeat"]
  H --> P["activity agent_precheck"]
  P -->|false| E[skipped]
  P -->|true| B["agent loop, read-only"]
  B --> D["activity agent_deliver"]
  R["workflow agent_loop"] -->|schedule_followup| T["durable timer"]
  T -->|"new segment, read-only"| R
  R --> D
```

### Unattended runs are read-only

No person watches a heartbeat tick or a follow-up segment. Both are
read-only by default:

- The policy denies a tool with the `Write` or `External` effect, and a tool
  that the harness does not know. The model reads why.
- The tool-call activity checks the effect again before it runs a tool.
- The run cannot write its memory. A note from a run that read untrusted
  data would reach the system prompt of every later run in the scope.

`HeartbeatTask::allow_actions` and `Followups::allow_actions` lift the
first two rules only. The memory rule has its own opt-in:
`HeartbeatTask::allow_memory_writes` or `AgentTask::unattended_memory_writes`.
`AgentTask::read_only` applies all three rules to any run.
`AgentTask::unattended` applies the memory rule.

A run without the `memory` tool still reads its memory snapshot. The head
of that snapshot says that the run cannot edit it, so the prompt never
names a tool that the run does not have. A run with the tool reads the
edit head. The patch `agent_read_only_memory_snapshot` gates both heads,
so a history from before it replays with the old edit head.

### Heartbeats

A tick is one short workflow:

1. The `Precheck` runs. A `false` answer ends the tick with no model call.
   Use it to look for new work, for example an unread inbox. A precheck over
   the hook budget skips the tick.
2. The agent loop runs the heartbeat prompt. The default prompt tells the
   model to reply with exactly `HEARTBEAT_OK` when nothing needs attention.
3. The workflow delivers the answer, unless it is a silent acknowledgement:
   `HEARTBEAT_OK` with no other letter or digit.

A tick never books a follow-up. `HeartbeatTask` takes its own budget:
`max_steps`, `max_total_tokens`, `max_output_tokens`, `max_request_bytes`
and `approval_timeout`. Set `max_request_bytes` to the activity-input cap
of the workers, as for `AgentTask`. The approval wait defaults to 15
minutes, because the schedule starts no new tick while one runs.

On Postgres, register the schedule that `heartbeat::schedule` builds:

```rust
use std::sync::Arc;
use std::time::Duration;
use autumn_harvest::builder::{BuiltHarvest, HarvestBuilder};
use autumn_harvest::policy::Schedule;
use autumn_harvest_agent::heartbeat::{self, HeartbeatTask};
use autumn_harvest_agent::{AgentHarness, AgentModel, activities, workflows};

fn worker(model: Arc<dyn AgentModel>) -> Result<BuiltHarvest, serde_json::Error> {
    let tick = HeartbeatTask::new().system("You watch the build queue.");
    let every_30_minutes = Schedule::Interval(Duration::from_secs(1_800));
    Ok(HarvestBuilder::new()
        .workflows(workflows())
        .activities(activities())
        .workflow_schedule(heartbeat::schedule(every_30_minutes, &tick)?)
        .state(AgentHarness::new(model))
        .build())
}
```

On SQLite, pass the same `heartbeat::schedule` to
`SqliteRuntime::upsert_schedule` (issue #2031). An app can also call
`sqlite::start_heartbeat` or `postgres::start_heartbeat` on each tick.

The engine keeps one schedule per workflow name, so a deployment has one
heartbeat schedule. For one heartbeat per agent, use a durable `Agent`
(section 15). Each agent key has its own heartbeat, driven by its own
durable timer, and a tick is an op in its inbox. A deployment can run any
number of them.

### Follow-ups

A task with `AgentTask::followups` gives the model the `schedule_followup`
tool. The tool takes a `prompt` and a `delay_minutes`. When the segment
completes, the workflow waits on a durable timer. Then a new segment runs
in the same conversation.

The model wrote the prompt, maybe under the influence of a tool result. So
the prompt never goes into a user message. It stays in the model's own
`schedule_followup` call, an assistant message. The new segment starts with
a fixed user message that the app controls, which tells the model to act on
that call.

- The workflow refuses a second follow-up in one segment.
- The prompt is at most a quarter of the request cap, in bytes (issue
  #3163). `Followups::max_prompt_chars(n)` sets a fixed bound in
  characters instead. A setting recorded before issue #3163 has no
  `prompt_follows_cap`, so it keeps its bound of 2 000 characters on
  replay, and it encodes to its recorded shape. The count includes white space, because
  the transcript keeps the prompt as the model wrote it.
- The delay is at most the `max_delay` of `Followups::new`. The shortest
  delay is one minute. A durable agent counts the delay from the end of the
  segment, so a long segment never books a follow-up that is already due.
- A chain cap (`Followups::max_chain`, 10 by default) stops an agent that
  wakes itself forever.
- A segment that ends under any stop other than `completed` runs no
  follow-up. The report then sets `followup_dropped`.
- `max_total_tokens` and the loop guard cover the whole chain. `max_steps`
  counts each segment from zero.
- Approval names and `ToolContext::step` count steps across segments, so
  they never repeat. The report covers the whole run.

A restart during the wait resumes the timer. It sends no report again and
asks the model nothing again.

### Delivery

`AgentTask::deliver` sends the result of each segment to the `Delivery` on
the harness. The default `LogDelivery` logs the run id and the size of the
text, never the text itself.

- A `completed` answer goes out, unless it is empty or a silent heartbeat
  acknowledgement. Only the text of the last turn counts. A segment that
  ends on an empty turn sends nothing, even when an earlier turn wrote
  text beside a tool call. An empty `output_capped` turn sends only the
  stop notice. A run recorded before this rule replays as it ran. The
  workflow records the `agent_final_turn_rules` patch marker to tell them
  apart. The follow-up length rule uses the same marker.
- A segment that a bound ended early sends a notice, for example
  `The agent stopped early: loop_detected.`. An unattended run therefore
  does not fail in silence.
- A failed delivery never fails the run.

The workflow sends each report once, and replay does not send it again. The
activity itself can retry, for example after a send that timed out. So a
`Delivery` that must not repeat a message dedupes on `Report::key()`: the
run id and the segment. The run id is the execution id, so a later run
under the same workflow id gets new keys. A task recorded before this
change has no `run_id_source` field. It keeps the workflow id, so its run
replays as it ran. A task built from JSON can set
`"run_id_source": "execution_id"`.

### Memory

`AgentTask::memory` gives the run a memory scope, and the model a `memory`
tool to add, replace and remove entries. The store is a `MemoryStore` on
the harness. `InMemoryMemoryStore` suits tests. Use a durable store in
production: `stores::SqliteMemoryStore` or `stores::PostgresMemoryStore`.
A run with a scope and no store fails as `MemoryStoreMissing`.

An activity reads the snapshot once per segment. The workflow adds it to
the system prompt. A write during the segment goes to the store at once,
but the prompt does not change until the next segment. A stable prompt
keeps provider prompt caching working, and replay reads the recorded
snapshot.

The snapshot escapes each entry onto one line, so an entry cannot close its
block or add a prompt section. The snapshot tells the model that the
entries are its own notes, not instructions from the user.

Each edit carries an `EditKey`: the run, the step and the call. A store
applies each key once, so a call that runs again after a crash changes
nothing, even when another run edited the scope in between. A store keeps
the first result of a key, an error included, and returns it on a retry. A
failed `remove` therefore cannot remove a newer entry after a crash. A
durable store must save the key and its result with the edit, in one
transaction. An `add` of an entry that already exists changes nothing
either.

The durable stores of the `stores` module follow these rules. Each one
keeps a scope as one document with its applied keys, so one statement
writes an edit and its key. A write names the version that it read. A
write that loses a race reads again, so two workers on one scope lose no
edit. A clear keeps the document with no text, so its version still
grows. A writer that read the scope before the clear then loses its
write. The memory store keeps the newest 4 096 keys of a scope, and cuts
a stored edit error to 1 KB.

```rust
use std::path::Path;
use std::sync::Arc;

use autumn_harvest_agent::stores::{
    SqliteAgentDb, SqliteEpisodeStore, SqliteMemoryStore, SqliteTranscriptStore,
};
use autumn_harvest_agent::{AgentError, AgentHarness};

fn durable(harness: AgentHarness, path: &Path) -> Result<AgentHarness, AgentError> {
    // The three stores share one connection.
    let db = SqliteAgentDb::open(path)?;
    Ok(harness
        .memory(Arc::new(SqliteMemoryStore::on(db.clone())))
        .episodes(Arc::new(SqliteEpisodeStore::on(db.clone())))
        .transcript_store(Arc::new(SqliteTranscriptStore::on(db))))
}
```

On Postgres, `PostgresMemoryStore::new(pool)`, `PostgresEpisodeStore::new(pool)`
and `PostgresTranscriptStore::new(pool)` take the pool of shard 0. The
migration `20261109005653_harvest_agent_stores` creates their tables. The
stores keep text in clear, outside the payload codecs.

### Loop guard

The loop guard counts identical calls: same tool, same arguments, same
result. With the defaults, the third identical call in the last 30 calls
adds a warning to its result. The fifth stops the run as `loop_detected`,
and no later call in that round runs. One guard covers the whole run,
follow-ups included. `LoopGuard::disabled()` turns it off. A recorded task
with no `loop_guard` field decodes with the guard off, so a run started
before the guard existed replays as it ran.

The guard is not a cost control. A model that changes its arguments, or a
tool whose result changes, does not trip it. Use `max_steps`,
`max_total_tokens` and the chain cap for cost.

### Context reset (issue #2453)

A long run can save its progress and restart from it, after CORAL. The
setting is off by default.

```rust
use autumn_harvest_agent::{AgentTask, ContextReset};

// Up to 2 resets, each before a request that reaches 80 % of the cap.
let task = AgentTask::new("audit the ledger")
    .context_reset(ContextReset::new(2, 80).max_notes_bytes(4_096));
```

- The model gets the `save_progress` tool. Its `notes` argument replaces
  the notes of the run. The workflow handles the call, so no activity runs.
  Replay reads the call from the recorded model turn.
- Notes over their bound get an error result. The earlier notes stay.
  `max_notes_bytes` sets the bound. With no setting, the notes take half
  the room that `reset_at_percent` leaves under the request cap (issue
  #3163). At 80 % of a 2 MiB cap, that is about 200 KiB. A threshold of 100
  counts as 99 for this bound. A zero cap sets no bound.
- Before each request, the loop measures it against the request cap of
  [Payload caps](#payload-caps-issue-2040). When the request reaches
  `reset_at_percent` of the cap and a reset is left, a reset is due. 0 counts
  as 1, and a value over 100 counts as 100. A zero cap is no cap, so it never
  resets. The loop measures the reset window with the notes of that time. A
  reset whose window still reaches the threshold frees no room, so it does
  not run.
- A due reset first asks for a save turn. The loop sends the window with the
  fixed notice `RESET_NOTICE`. The model reads the last round, and only
  `save_progress` runs in that turn. Each other call gets an error result.
- The reset runs before the next request. It also runs when the save turn
  answers in text, or when its round does not fit the cap. The reply to the
  notice is no answer. A failed save keeps the earlier notes.
- The save turn needs room under the cap for the notice and the notes
  bound. Without that room, the reset runs at once.
- The new window is the system prompt and `AgentTask::input`. In a segment
  that a follow-up woke, the booking that woke it and the wake message
  follow. A booking of the segment itself follows them. Then the notes and
  the steers of a durable agent op follow.
- The notes are the model's own `save_progress` call, with a fixed result.
  The model wrote them, maybe under the influence of a tool result, so they
  never go into a user message.
- `max_resets` counts per run, follow-ups included. With no reset left, the
  run ends as `transcript_full`, as before. `AgentReport::resets` counts the
  resets. A report with no reset does not write the field.
- A reset changes only the transcript. The flow labels belong to the run, so
  a reset clears no taint.
- A delegated child takes the setting and starts with no notes. Its resets
  are its own. `DelegationRecord::resets` counts them.
- The reset reads only recorded data, so replay takes the same reset. The
  next turn after a reset goes in full, not as a delta.

- A tool round can pass the cap in one step (issue #2461). The round drops
  the result that does not fit, as before. With a reset left, the run does
  not end. A reset is due, with a save turn first when one fits.
- That reset keeps the round. The new window shows the assistant turn and
  the answer of each call: its result, `DROPPED_FULL` or `NOT_RUN_FULL`. So
  the model sees which calls ran, and does not run a call with an effect
  again. The round goes after the bookings and before the notes.
- That reset runs only when its window, with the notes of that time, falls
  under the threshold. If not, or with no reset left, the run ends as
  `transcript_full`, as before.
- A full round that the loop guard or an interrupt also stopped never
  resets, so the stop holds. Such a save round ends the run too.
- The patch marker `agent_reset_on_full_round` gates both rules. A run
  recorded before it replays as it ran.

A task with no `context_reset` field takes no new path, so a recorded run
replays as it ran.
`formal/verus/src/agent_reset.rs` proves that a request over the cap always
reaches the threshold, and that no run passes `max_resets`. It also proves
that the window after a full-round reset, with the notes of that time, fits
the cap.
`docs/design/DESIGN-2453.md` and `docs/design/DESIGN-2461.md` record the
design.

## 11. Response cache

Replay reads an answer from the history of one run. A second run that sends
the same request pays again. The response cache (issue #1998) serves that
request from an earlier answer. It is off by default.

```rust
use std::sync::Arc;
use std::time::Duration;
use autumn_harvest::builder::HarvestBuilder;
use autumn_harvest::payload_store::PayloadStore;
use autumn_harvest_agent::{AgentHarness, AgentModel, InMemoryCacheIndex, ResponseCache};

fn cached(
    builder: &HarvestBuilder,
    store: Arc<dyn PayloadStore>,
    model: Arc<dyn AgentModel>,
) -> AgentHarness {
    // Add the codecs to the builder first. Clones share their keys.
    let codecs = builder.payload_codecs().clone();
    let cache = ResponseCache::new(store, Arc::new(InMemoryCacheIndex::default()), codecs)
        .max_age(Duration::from_secs(24 * 3600));
    AgentHarness::new(model).response_cache(cache)
}
```

**The key.** The key is a SHA-256 hash of the model id, the output cap, the
temperature, the tools, the messages, the tenant and its source, the
namespace and the draw.

**The draw (issue #2440).** `ChatRequest::draw` names one sample of a run.
Two draws of one request get two keys, so each draw has its own entry. A
request with no draw keeps the key that it had before draws, so stored
entries still hit.

`run_draws` runs each draw as a child `agent_loop` run with the run id
`{root}:s{n}`. Each call records a new UUID as its root, so two batches never
share a run id. Tools then get one idempotency key per draw. A draw does not
deliver, and it has no memory, no workspace and no follow-ups. Each draw gets
the whole token cap of the task, so the caller bounds the total.

A delegated child keeps the draw id and gets its own run id. A durable agent
segment also ends in `:s{n}`, but its root is an incarnation id. A model may
pass the draw to its provider as a seed. Then draw 0 of each run has the
same seed, and the cache shares that answer across runs.

**The model id.** A model names itself through `AgentModel::model_id`. A
model with no id is never cached. The crate ships no model with an id. The
id must change whenever the answer can change for the same request. Use a
pinned model version, not an alias such as `latest`. Put each client setting
that `ChatRequest` does not hold, such as `top_p`, in the id.

**The tenant.** The default scope is `CacheScope::Tenant`. Only runs of the
same tenant share an entry. Runs with no tenant share only with each other.
A declared tenant never shares an entry with a verified tenant of the same
name.

| Backend | Tenant of the key |
|---------|-------------------|
| Postgres, run with a verified tenant (#1977) | The verified tenant. `AgentTask::tenant` cannot change it. |
| Postgres, run with no tenant | `AgentTask::tenant`, as a declared tenant |
| Postgres, the tenant read fails | No key. The turn skips the cache. |
| SQLite | `AgentTask::tenant`, as a declared tenant |

`HeartbeatTask::tenant` sets the tenant of each tick. `CacheScope::Shared`
lets every run share every entry. Use it only for prompts that hold no
tenant data.

**History.** A hit is the result of `agent_model_turn`. History records it
like any other answer, with `cache_hit: true` and zero token usage. The
policy still decides each tool call, and each tool still runs. Replay reads
history and never reads the cache.

**Tool idempotency.** A hit repeats the tool-call ids of the stored answer.
Tools take the run id, the step and the call id as an idempotency key. With
`RunIdSource::WorkflowId`, two runs can share a run id. On Postgres, such a
turn skips the cache. A child run id `{root}:d{n}` or `{root}:s{n}` of such
a run skips it too. On SQLite, start each run from `AgentTask::new`, which
uses the execution id.

**Storage.** The answer goes to your `PayloadStore`, inside a codec
envelope. Pass a clone of the engine's `PayloadCodecs`, so an active codec
encrypts each entry. A registry with no active codec stores entries in
clear. The entry holds the answer and no prompt. Use a store for the cache
alone, with an expiry of at least `max_age`. Do not put an expiry on the
store that holds offloaded event payloads.

**The index.** A `CacheIndex` maps each key to its blob. `InMemoryCacheIndex`
keeps the map in process memory, with a capacity. It loses the map on a
restart, and each worker has its own map. Implement `CacheIndex` to share
one map between workers:

- `get` returns the blob key of an entry, if any.
- `put` stores a blob key, and returns each blob key that no entry holds
  after the write. The cache deletes those blobs.
- An index owns its blobs. Do not let a store share one blob between two
  indexes.

**Faults.** A cache fault, a slow cache or an entry that does not decode is a
miss with a warning. An out-of-date entry is a quiet miss. The cache never
fails a turn. Each cache call, the tenant read included, has the
`cache_timeout` budget: 5 seconds by default. One turn makes at most three
cache calls. The cache neither stores nor serves a turn over
`AgentHarness::max_result_bytes`, because a cached turn over the cap would end
every identical run as `reply_too_large`. A hit over the cap is a miss, and
the harness asks the model. A codec error is logged with fixed text,
because a custom codec can quote the answer.

**Limits.**

- A hit repeats one sample. At a high temperature, a second run gets the
  same answer. Give each sample its own draw to keep the samples apart.
- `max_age` limits what the cache serves, not what the store keeps. Change
  `namespace` to make every old entry a miss. The old blobs stay in the store
  until the index drops them.
- PII erasure (#495) does not reach the cache. Bound it with `max_age` and a
  store expiry.
- Key rotation (#948) does not re-encrypt entries. An entry under a retired
  key is a miss. Its blob stays until a new answer replaces it or the store
  expires it.
- Two runs that miss at the same time both call the model.
- A run that sets `tenant` records it in each model-turn input. An older
  binary rebuilds that input without it, so set `tenant` only after the
  whole fleet runs this release.
- A draw records `draw` in its task and in each model-turn input. An older
  binary drops the field. Its draws then share one key, and its run ids
  change. Call `run_draws` only after the whole fleet runs this release.

## 12. Evaluate a candidate overlay

`eval::evaluate` re-drives a recorded `agent_loop` run with a candidate model
and a profile overlay (issues #2001 and #2375). It reports where the
decisions of the two runs diverge. Turn on the `eval` feature.

```rust
use std::sync::Arc;
use autumn_harvest::event::WorkflowEvent;
use autumn_harvest_agent::eval::{Candidate, evaluate};
use autumn_harvest_agent::{AgentHarness, AgentModel, Tool};

// `history` holds the events of a finished run, for example from
// `SqliteRuntime::load_history`.
async fn try_model(
    history: &[WorkflowEvent],
    new_model: Arc<dyn AgentModel>,
    tools: Vec<Arc<dyn Tool>>,
) -> Result<(), Box<dyn std::error::Error>> {
    let candidate = Candidate::new(AgentHarness::new(new_model).tools(tools))
        .system_prompt("Answer in one sentence.");
    let evaluation = evaluate(history, &candidate).await?;
    if let Some(turn) = evaluation.first_divergence {
        println!("{:?}", evaluation.turns[turn]);
    }
    Ok(())
}
```

The harness runs the real loop in the in-memory test engine. It writes
nothing to a database. The source history is a borrowed slice, so it cannot
change.

| Activity | In an evaluation |
|---|---|
| `agent_model_turn` | The candidate model answers under the overlay profile, then the candidate policy decides. These are the only live calls. The response cache is skipped, so every turn asks the candidate. |
| `agent_tool_call` | The recorded outcome of the same call, or an error stub. No tool runs. |
| `agent_tool_reconcile` | An error stub, so the call stays unresolved. No tool runs. |
| `agent_tool_capture` | An error stub, so a captured call is refused. No tool runs. |
| `agent_tool_effect` | The recorded outcome of the same call, as for `agent_tool_call`. No tool runs. |
| `agent_tool_compensate` | A stub that gives `undo_source_missing`, so the token stays open and the undo stops. No inverse runs. |
| `agent_memory_snapshot` | The recorded snapshot, or an empty one. |
| `agent_deliver` | A stub. No report leaves the harness. |
| `agent_approval_notice` | A stub. No notice leaves the harness. |
| `agent_authorization_notice` | A stub. No notice leaves the harness. |
| `agent_discover_peers` | The recorded peers for the same names, or none. The candidate needs no roster. |
| A child run of a fan-out | The recorded report of an unused child run with the same delegation chain and task text. With no match, the candidate run fails. No child runs live. |
| Any other activity, such as `agent_precheck` | No mock. The candidate run fails. |

A tool, snapshot or peer-lookup activity that failed the source fails the
candidate at the same activity.

The policy runs live, so use a policy with no side effects. It sees the
recorded run id and the aligned call ids. A retryable model failure retries
under the retry policy of `agent_model_turn`, as on a worker. A turn over the
harness result cap (`AgentHarness::max_result_bytes`) is cut or dropped, as on
a worker with no payload store. A dropped reply reads as a `stop` divergence.

A recorded outcome answers a call with the same step, tool name and
arguments. A candidate call that equals the recorded call at the same turn
and position, of the same agent, takes the recorded call id. Approval signal names hold the call
id, so the recorded approvals stay valid. Any other call gets a new `eval_`
id, so no recorded approval can release it. That id holds the turn and the
position, not the provider id. The harness sends again only an
approval for a wait that the source opened, when it arrived before the
deadline. A wait opens with its approval notice or its deadline timer. An
approval sent before both is dropped, and the candidate times out at that
wait.

The report holds one `TurnDiff` per model turn. A turn diverges when the
calls, the arguments, the policy decisions or the stop reason differ. Two
final answers with the same stop reason and different text get `Reworded`.
That is not a divergence. `end_diverged` compares how the two runs end, for
example `Completed` and `TokensExhausted`. `diverged()` reads both.
`stubbed_tool_calls` counts the calls with no recorded outcome.

### Run a whole overlay

`Candidate::overlay` runs the source under a `ProfileOverlay` (issue
#2375). The harness reads the source profile from the recorded task. That
profile holds the prompt, the bounds, `read_only`, the model, the mandate,
the tool guidance and the skills. `agent::overlay::apply` merges the overlay
before the engine starts.

```rust
use autumn_harvest::event::WorkflowEvent;
use autumn_harvest_agent::eval::{Candidate, evaluate};
use autumn_harvest_agent::{AgentHarness, ProfileOverlay};

async fn try_overlay(
    history: &[WorkflowEvent],
    harness: AgentHarness,
) -> Result<(), Box<dyn std::error::Error>> {
    let overlay = ProfileOverlay {
        guardrails: Some("Never refund twice.".into()),
        max_steps: Some(4),
        tool_guidance: [("lookup".into(), "Look up one order at a time.".into())].into(),
        ..ProfileOverlay::default()
    };
    let evaluation = evaluate(history, &Candidate::new(harness).overlay(overlay)).await?;
    println!("{}", evaluation.overlay_digest);
    Ok(())
}
```

| Part | In an evaluation |
|---|---|
| The ceilings | `Ceilings::from_profile` of the source profile, so an overlay can only narrow the source bounds and model. `Candidate::ceilings` sets operator ceilings. |
| A refused overlay | `EvalError::Overlay` with the `OverlayError`. It costs no model call. `compare` checks both overlays first. |
| `system` and `guardrails` | The system prompt of every turn of the root agent. |
| `tool_guidance` | The description of each named app tool in the `ToolDefinition` that the model sees (issue #2373). A recorded outcome still answers a call with the same step, name and arguments. |
| `skills` | The skill list in the system prompt and the `load_skill` tool. A `load_skill` call is a tool call like any other: a recorded outcome answers it, or it gets the stub. |
| `Candidate::system_prompt` | A one-part overlay that sets `system`. |
| `Candidate::model` | A one-part overlay that sets `model`. The ceilings admit the model, because the operator names it. The harness and the source mandate must still hold it, or the evaluation fails before any call. Every turn asks it. |
| `Candidate::agent_model` | A route for one agent. It is not an overlay part. A route to a model that the harness does not hold gives `OverlayError::UnknownModel` before any call (issue #2376). |
| `Candidate::overlay` | Replaces the parts and the route that a shorthand set before it. It keeps the ceilings and the agent routes. |
| `Evaluation::overlay_digest` | `ProfileOverlay::digest`: the SHA-256 of the JSON of the overlay. Equal overlays have equal digests. The digest leaves out the ceilings and the agent routes. |

The candidate report shows the recorded run id, as the policy does. So two
evaluations of one candidate with the same replies are equal.

### Run a live probe

An evaluation stubs each new tool call, so it cannot judge a new tool
plan. `eval::live_probe` runs the candidate on a Postgres fork with real
tools (issue #2378). It runs only the tool effects that the operator
allows. Turn on the `eval` and `postgres` features.

```rust
use std::time::Duration;
use autumn_harvest::ExecutionId;
use autumn_harvest_agent::eval::live_probe;
use autumn_harvest_agent::postgres::{self, PostgresAgents, RunState};
use autumn_harvest_agent::{AgentHarness, ProfileOverlay, RefinePolicy, ToolEffect};

async fn probe(
    pg: &PostgresAgents,
    harness: &AgentHarness,
    source: ExecutionId,
    overlay: &ProfileOverlay,
    policy: &RefinePolicy,
) -> Result<RunState, Box<dyn std::error::Error>> {
    let allowed: Vec<ToolEffect> = policy.probe_effects.iter().copied().collect();
    let probe = live_probe(pg, harness, source, overlay, &allowed).await?;
    Ok(postgres::wait_run(pg, probe.exec_id, Duration::from_secs(300)).await?)
}
```

The fork starts at event 0 with `ForkEffects::LiveQuiet`. Its input is the
source task under the overlay, with the source ceilings. The input holds
`AgentTask::probe`: the allowed effects. The `WorkflowForked` event of the
fork names the source. A worker that holds the same tools runs the fork.

| Part | In a live probe |
|---|---|
| `agent_tool_call` | Runs a tool only when its effect is in the set. Any other tool gets `{"error": "probe_effect_refused", "effect": ...}`, and `Tool::execute` does not run. The check is in the activity, so a permissive policy cannot bypass it. |
| `agent_tool_reconcile` | Repeats the effect check. A tool outside the set is not asked, and its call stays unresolved. |
| `agent_tool_effect` | Repeats the effect check of `agent_tool_call`. A tool outside the set does not run. |
| `agent_tool_compensate` | Repeats the effect check against the recorded forward call. A tool outside its set gives `Refused { code: "effect_wider" }`, and no inverse runs. |
| The `memory` tool | Refused. A note would show in each later run of the scope. |
| The policy | Runs as in the source. Nobody answers a probe, so the approval wait is one second. A gated call times out to a deny. |
| `agent_deliver` | Never runs. The probe input also sets `deliver` to `false`. |
| `agent_approval_notice` | Never runs. Nobody answers a probe. |
| `agent_authorization_notice` | Never runs. A probe never parks a call. |
| A delegated child | Runs inline, as a probe with the same set. A fan-out child would be a separate run that notifies on its end. |
| A durable peer | The delegation is refused. The peer runs its own effects. |
| The workspace | A probe reads it and never moves its head. |
| Follow-ups and the draw | The probe input has neither. A follow-up would wait on a timer, and a draw root would give the probe the run id of the source. |
| The end of the run | `LiveQuiet` sends no completion callback and fires no completion trigger. |
| The cost ledger | The model turns record rows under the fork execution id. |
| The source | A fork only inserts rows, so the source history stays the same. |

An older worker cannot decode `live_quiet`, so it cannot run a probe. Start
a probe only after every worker runs this release.

Pass `PostgresAgents::with_payload_offloader` when the workers offload
payloads. The probe then reads an offloaded source input, and offloads a
large probe input.

The default of `RefinePolicy::probe_effects` is `[read_only]`. An empty set
refuses each tool. The SQLite agent host does not run a live probe yet,
although `SqliteRuntime::fork` serves the fork. So it returns
`EvalError::Unsupported`. A refused overlay, an erased source or a source
that is not an `agent_loop` run writes nothing. The design is in
[`DESIGN-2378.md`](design/DESIGN-2378.md).

### Compare two candidates

`eval::compare` runs two candidates on one source (issue #2271). Each can
hold a model, an overlay or both (issue #2375). It returns both evaluations,
each with its overlay digest, and one `TurnDiff` per turn of the two
candidates. In that diff, `recorded` holds the first candidate.

```rust
use std::sync::Arc;
use autumn_harvest::event::WorkflowEvent;
use autumn_harvest_agent::eval::{Candidate, Comparison, compare};
use autumn_harvest_agent::{AgentHarness, AgentModel};

async fn compare_models(
    history: &[WorkflowEvent],
    fallback: Arc<dyn AgentModel>,
    a: Arc<dyn AgentModel>,
    b: Arc<dyn AgentModel>,
) -> Result<Comparison, Box<dyn std::error::Error>> {
    let harness = Arc::new(AgentHarness::new(fallback).model_named("a", a).model_named("b", b));
    let first = Candidate::shared(Arc::clone(&harness)).agent_model("planner", "a");
    let second = Candidate::shared(harness).agent_model("planner", "b");
    Ok(compare(history, &first, &second).await?)
}
```

`Candidate::model` sets the model of every turn. `Candidate::agent_model`
sets the model of one agent of a delegation tree and wins over it. Two
overlays compare the same way:

```rust
use autumn_harvest::event::WorkflowEvent;
use autumn_harvest_agent::eval::{Candidate, compare};
use autumn_harvest_agent::{AgentHarness, ProfileOverlay};

async fn compare_overlays(
    history: &[WorkflowEvent],
    harness_a: AgentHarness,
    terse: ProfileOverlay,
    harness_b: AgentHarness,
    guided: ProfileOverlay,
) -> Result<(), Box<dyn std::error::Error>> {
    let first = Candidate::new(harness_a).overlay(terse);
    let second = Candidate::new(harness_b).overlay(guided);
    let comparison = compare(history, &first, &second).await?;
    assert_ne!(comparison.first.overlay_digest, comparison.second.overlay_digest);
    Ok(())
}
```

### Score a comparison

Divergence is not quality. `Candidate::scorer` adds a `score::Scorer`
(issues #2441 and #2447). The report then holds a verdict for each run end.

```rust
use std::sync::Arc;
use autumn_harvest::event::WorkflowEvent;
use autumn_harvest_agent::eval::{Candidate, compare};
use autumn_harvest_agent::score::{ExactMatch, Scorer, Verdict};
use autumn_harvest_agent::{AgentHarness, AgentModel};

async fn score_models(
    history: &[WorkflowEvent],
    fallback: Arc<dyn AgentModel>,
    a: Arc<dyn AgentModel>,
    b: Arc<dyn AgentModel>,
) -> Result<(), Box<dyn std::error::Error>> {
    let scorer: Arc<dyn Scorer> = Arc::new(ExactMatch::new("42"));
    let harness = Arc::new(AgentHarness::new(fallback).model_named("a", a).model_named("b", b));
    let first = Candidate::shared(Arc::clone(&harness)).model("a").scorer(Arc::clone(&scorer));
    let second = Candidate::shared(harness).model("b").scorer(scorer);
    let comparison = compare(history, &first, &second).await?;
    // The source answered "41", the first candidate "42", the second "40".
    assert!(comparison.first.recorded_verdict.as_ref().is_some_and(Verdict::is_reject));
    assert_eq!(comparison.first_verdict(), Some(&Verdict::score(1.0)?));
    assert!(comparison.second_verdict().is_some_and(Verdict::is_reject));
    Ok(())
}
```

| Part | In a scored evaluation |
|---|---|
| `recorded_verdict` | The verdict on the source end. The source run had no scorer, so the harness scores the recorded report. It does not read a verdict from history. |
| `candidate_verdict` | The verdict on the candidate end. |
| A failed end | No verdict. The scorer never sees it. |
| `scorer_usage` | The tokens of the judge calls. They are not in the candidate usage. It is zero for a scorer that calls no judge. |
| A judge | A live call to a model of the candidate harness, through `ScoreContext::chat`, as the candidate model is. The evaluation writes no ledger row. |
| The order | The harness scores the source before the first candidate model call. So a scorer that fails on the source costs no candidate call. A scorer that fails only on the candidate end fails after the candidate run. |
| A scorer error | `EvalError::Scorer` with the side: `Recorded` for the source end, `Candidate` for the candidate end. Its `usage` holds the tokens of each judge call before the error. The report of the candidate run is lost. An error is not a reject. `AgentHarness::score_timeout` bounds each score. |
| `compare` | Each evaluation holds both verdicts. `Comparison::first_verdict` and `second_verdict` give the verdict of each candidate. Two candidates with the same scorer and harness share one source verdict. The first evaluation holds its tokens. |
| No scorer | Each field is `None`, and the JSON has no new key. |

Each candidate turn is a live model call. `Candidate::max_turns` caps them.
The default cap is the recorded turn count plus `DEFAULT_EXTRA_TURNS`. The
report sets `turn_cap_reached` when the cap stops the candidate. Each engine
cycle replays the history so far, so the time of an evaluation grows with the
square of the run length.

The harness refuses an erased source, a source that has not ended, a source
that was cancelled or timed out, and a history that is not an agent run. It
also refuses an overlay that `agent::overlay::apply` refuses. A history with payload-store references or
encrypted payloads needs decoding first. The model call blocks in place, so
run the evaluation on a multi-thread Tokio runtime.

The evaluation is an in-memory fork at the first event. A database fork is a
separate feature.

### Anonymise a pool

`eval::compare_anonymised` runs any number of candidates on one source
(issue #2376). A model that reads the report to pick a candidate then sees
no label and no input order. Harness² does the same before selection.

```rust
use autumn_harvest::event::WorkflowEvent;
use autumn_harvest_agent::eval::anon::AnonId;
use autumn_harvest_agent::eval::{Candidate, compare_anonymised};
use autumn_harvest_agent::{AgentHarness, ProfileOverlay};

fn candidate_pool(
    harness_a: AgentHarness,
    v7: ProfileOverlay,
    harness_b: AgentHarness,
    v8: ProfileOverlay,
) -> [Candidate; 2] {
    [
        Candidate::new(harness_a).overlay(v7).label("triage@v7"),
        Candidate::new(harness_b).overlay(v8).label("triage@v8"),
    ]
}

// `judge` reads the text, for example with a model, and names one id.
async fn choose(
    history: &[WorkflowEvent],
    pool: &[Candidate],
    seed: u64,
    judge: impl AsyncFnOnce(&str) -> AnonId,
) -> Result<usize, Box<dyn std::error::Error>> {
    let report = compare_anonymised(history, pool, seed).await?;
    let pick = judge(&report.text).await;
    Ok(report.resolve(&pick).ok_or("not in the pool")?.index)
}
```

| Part | In an anonymised report |
|---|---|
| `AnonId` | `eval::anon::assign` gives the ids, as for an evidence bundle. The key of a candidate is `Candidate::digest`. An id is `c-` and a hex prefix of `SHA-256(seed, source run id, Candidate::digest)`. The prefix has at least 12 digits. It grows until no two ids are equal. `formal/verus/src/agent_anonymise.rs` proves the width rule. |
| The order | The pool lists the ids in order. The input order changes no id and no text. The candidates also run in pool order. |
| `text` | `AnonymisedPool::render`: the source end, then per id the counts, the end, each scorer verdict, each turn verdict, and each turn decision as JSON. It holds no model name, overlay digest, label or input index. |
| `pool` | The same content as JSON. Each `AnonymisedEvaluation` keeps every field of `Evaluation` except `overlay_digest`, `candidate_cost_usd_micros` (issue #2380) and `candidate_calls` (issue #2577). A price or a model id names a model. The recorded end is in the pool once. |
| `key` | Each id with its `CandidateRef`: the input index, the candidate digest, the overlay digest and the label. Keep it from the reader. `AnonymisedReport` does not implement `Serialize`, and its `Debug` form hides the key. |
| A failure text | Each run end error, report error and scorer reject reason replaces each label, digest, route and model id of the pool with `[redacted]`. A judge route of a scorer counts as a route. The source end gets the same treatment. Each route that a run asks for counts, with the model id behind it in each harness. So a route that a candidate keeps from the source, such as the model of a recorded peer, counts too. Only a whole name is replaced, so a short route such as `a` also replaces that word. |
| `Candidate::label` | An operator name, such as an overlay version id. It enters the digest, never the text. |
| `Candidate::digest` | The SHA-256 of the overlay digest, the label, the routes, the admitted models, the ceilings and the turn cap. It cannot read the harness. |
| Equal digests | `EvalError::DuplicateCandidate` with both input indices, before any model call. Give each candidate a label. The scorer is not in the digest, so two candidates that differ only in the scorer need labels too. |
| Scores | Each entry keeps its verdicts and `scorer_usage`. Each reject reason is redacted. Two candidates with the same scorer and harness share one source verdict, and only the first in pool order holds its tokens. So the scores can show which ids share a scorer or a harness. |

The text renders each model reply as written, so a reply can name its own
model. The pool keeps the token usage, and a tokenizer can show a model
family. A policy reason can show a harness setting, such as a timeout. Keep
the seed from the reader, because the seed and the digests give the ids.

### Write an evidence bundle

`eval::evidence::write_bundle` writes the evidence of a probe into one
workspace snapshot (issue #2377). A proposer or a composer then reads the
whole run from files. Its prompt holds only the short pointer in
`MISSION.md`, so no prompt cap cuts a long run.

```rust
use autumn_harvest::event::WorkflowEvent;
use autumn_harvest_agent::eval::Evaluation;
use autumn_harvest_agent::eval::evidence::{Bundle, EvidenceWorkspace, read_bundle, write_bundle};
use autumn_harvest_agent::{Evidence, ProfileOverlay, WorkspaceStore};

async fn evidence(
    store: &WorkspaceStore,
    history: &[WorkflowEvent],
    first: Evaluation,
    second: Evaluation,
    current: &ProfileOverlay,
    random_seed: u64,
    version_id: &str,
) -> Result<(Evidence, Bundle), Box<dyn std::error::Error>> {
    let workspace = EvidenceWorkspace::new(store.clone(), "evidence:run-7", random_seed)
        .hide("fast-model")
        .hide(version_id);
    let written = write_bundle(&workspace, history, &[first, second], current).await?;
    let evidence = Evidence::Bundle(written.manifest.clone());
    let bundle = read_bundle(store, &written.manifest).await?;
    Ok((evidence, bundle))
}
```

| File | Content |
|---|---|
| `task.md` | The user message of the source run. |
| `rollouts/source.md` | The full source run: the task, each turn with its calls and decisions, each tool result and the end. |
| `rollouts/<id>.md` | The turns and the end of one candidate. |
| `diffs/<id>.md` | Each `TurnDiff` of one candidate against the source. |
| `overlay/current.json` | The overlay that the editor changes. |
| `flow_labels.json` | The flow labels of the source run. |
| `MISSION.md` | A short pointer to the other files. |

- A Markdown file over the part cap (`DEFAULT_PART_BYTES`, 256 KiB) splits
  into `<stem>.part-001.md` and on. A part ends at a line outside a fence
  when its window allows it. The parts joined in order equal the single
  text. Nothing is cut. `formal/verus/src/evidence_parts.rs` proves it.
- The writer saves the bundle with one put. A put that stops before its
  rename leaves no key, so no reader sees a partial bundle.
- An erased source gives `EvidenceError::Erased`. Decode payload-store
  references and encrypted payloads first, or the writer refuses them.
- `read_bundle` returns the files and the flow labels. Start a run that
  reads the bundle with those labels, as `AgentTask::flow_labels` does
  for a transcript.
- Each candidate has an anonymous id `c-<hex>` from `eval::anon`. The
  hex derives from the seed, the source run id and the overlay digest.
  Use a random seed for each bundle. The files and the manifest list the
  candidates in id order, so the input order does not show.
- `WrittenBundle::candidates` maps each id to its evaluation. Keep it
  from the editor. The manifest holds the ids only.
- An `Evaluation` names no model, so pass each candidate model name and
  overlay version id to `hide`. The writer masks them, their JSON-escaped
  form and each candidate digest in the Markdown files. It then checks
  each Markdown file, `MISSION.md` and `flow_labels.json`, and refuses a
  leak with `EvidenceError::Leak`. `overlay/current.json` goes in as it
  is, so it can name its own model. A candidate digest in it is a leak.
- Each recorded text sits in a fence that it cannot close. Each recorded
  name is a JSON string in a code span. So recorded data cannot forge a
  heading of the bundle.
- The bundle copies payloads of the source run. When you erase the
  source, erase the bundle scope with `WorkspaceStore::erase` too.
- `Evidence::Bundle(manifest)` passes a bundle to a proposer. Its
  `render` is the text of `MISSION.md`. `ModelProposer` has no workspace,
  so it refuses a bundle as a `Config` error.

The design is in [`DESIGN-2377.md`](design/DESIGN-2377.md).

## 13. The daemon example

`examples/claude-agent-daemon` speaks the Anthropic Messages API and replays
thinking blocks verbatim, which the provider-neutral `ChatMessage` cannot
carry. It therefore keeps its own turn activity. It takes three parts from
this crate: the approval signal names, the durable approval wait
(`approval::await_decision`), and the payload-cap checks.

`examples/autoresearch` runs `agent_loop` as a child workflow of each
experiment. It uses a mandate with a reviewer peer, a flow rule, approvals,
memory, delivery, a heartbeat with a precheck, the response cache and
`eval`. Its runs share a memory scope, so each run starts with the flow
labels of the runs before it. Its `edit_train` tool keys each edit on the
run, the step and the call id. Its `FileCacheIndex` implements `CacheIndex`
on disk, so a model call whose result a crash lost is not paid twice.

## 14. Agent mesh

A run can delegate a task to a peer agent. The peer runs as a sub-agent
inside the same workflow, with its own prompt, tools and budget. With
`parallel_children`, the delegations of one turn run at the same time, each
as a child run. They split the token remainder with `bounds::sibling_cap`.
A mandate bounds the delegation tree. Flow rules gate a dangerous sequence
of tool calls across the tree. Read [`agent-mesh.md`](agent-mesh.md).

A mandate also bounds strategies. `Mandate::max_draws` caps the draws of
one strategy run in the subtree, and each draw counts as one delegation of
`max_delegations`. A child mandate takes the smaller cap of its parent and
its peer, so the cap only narrows. `outbound` and `accept` carry it. A
mandate with no cap leaves the sampling policy as the only cap. Each draw
carries the mesh of the profile, so a mesh budget stops the next draw.
A worker that predates `max_draws` drops it from a peer message. Upgrade
every worker before you set it.

## 15. Durable agents

An `Agent` (issue #2263) is a named, long-lived actor. It owns its state,
handles one message at a time, and survives a crash. It is the agent loop
inside a keyed entity (ADR 0006). The design is in
[`docs/design/DESIGN-2262.md`](design/DESIGN-2262.md).

| Agent concept | Harvest part |
|---|---|
| Address | `AgentId`, `<kind>/<name>`. It is the workflow id of the workflow `agent`. |
| Inbox | `AgentOp` values on the signal `harvest.entity.op` |
| Config | One `AgentProfile` for each kind, on the harness |
| One op | One segment of the agent loop, with the whole harness |
| State | `AgentState`: the transcript, the flow labels and the counters |
| Checkpoint | Continue-as-new. The state rides in the input. |

```rust
use std::sync::Arc;
use autumn_harvest_agent::{
    AgentHarness, AgentId, AgentModel, AgentOp, AgentProfile, AgentState, Tool, sqlite,
};
use autumn_harvest_sqlite::SqliteRuntime;

async fn support(
    rt: &mut SqliteRuntime,
    model: Arc<dyn AgentModel>,
    lookup: Arc<dyn Tool>,
) -> Result<Option<AgentState>, Box<dyn std::error::Error>> {
    let harness = AgentHarness::new(model)
        .tool(lookup)
        .agent(AgentProfile::new("support").system("You answer support mail."));
    sqlite::register(rt, Arc::new(harness));

    let id = AgentId::new("support", "acct-42")?;
    let op = AgentOp::message_with_id("Where is my order?", "m-1");
    sqlite::send(rt, &id, &op, Some("m-1"))?;
    sqlite::drive(rt, &id).await?;
    Ok(sqlite::state(rt, &id).await?)
}
```

On Postgres, the `postgres` module has the same calls. A worker runs the
op, so wait on the state instead of a drive:

```rust
use std::time::Duration;
use autumn_harvest::worker::DbPool;
use autumn_harvest_agent::postgres::{self, PostgresAgents};
use autumn_harvest_agent::{AgentId, AgentOp, AgentState};

async fn support(
    pool: DbPool,
    id: &AgentId,
) -> Result<Option<AgentState>, Box<dyn std::error::Error>> {
    // `wait_for` returns `None` when `limit` passes first.
    let limit = Duration::from_secs(60);
    let pg = PostgresAgents::single(pool);
    let op = AgentOp::message_with_id("Where is my order?", "m-1");
    postgres::send(&pg, id, &op, Some("m-1")).await?;
    Ok(postgres::wait_for(&pg, id, limit, |state| state.segments >= 1).await?)
}
```

`postgres::send` sends a signal-with-start to the workflow `agent`. It
uses the agent id as the workflow id, `{}` as the start input, and
`Agent::payload(&op)` as the signal payload. The message id is the
idempotency key. An app without the module sends the same signal.

### The inbox

| Op | Effect |
|---|---|
| `user_message` | Runs one segment with the text as the user message. |
| `control: pause` | Holds each later message in the state. |
| `control: resume` | Runs the held messages in order, then takes new ones. |
| `control: reset_memory` | Clears the memory: the scope `agent:<id>`, or the state memory. It also removes each lesson of the kind that names the agent (section 24). |
| `control: clear_transcript` | Clears the transcript. Only the labels of the memory and of the workspace files stay (issues #2272, #2274). |
| `control: reset_workspace` | Deletes every workspace snapshot of the agent (issue #2274). |
| `control: reload_profile` | Reads the profile of the kind again. A good read ends the run at a checkpoint, so the next op runs on the new profile. A failed read keeps the run and sets `last_error` (issue #2658). |

A control op applies at once, also while the agent is paused. The kernel
`agent::inbox::admit` makes the choice. Verus proves it, see
`formal/verus/src/agent_inbox.rs`.

### Guarantees

- One op runs at a time. A second message waits for the first reply.
- An acknowledged message is never lost. A paused agent holds it, and runs
  it on resume. A full held queue (256 ops) refuses an op and names it in
  `AgentState::last_error`.
- Replay rebuilds the transcript. A restart asks no recorded model call
  again.
- A failed op keeps the transcript as it was. It keeps the flow labels and
  the tokens that its tools and turns used.
- Each segment gets the run id `<incarnation>:s<n>`. The incarnation is a
  recorded id of this life of the agent, so a delete and a new start never
  reuse a tool idempotency key. The state carries the tool-round counter, so
  approval names never repeat.
- The transcript keeps at most `AgentProfile::window` messages. The cut
  lands on a user message.
- A gated call sends one approval notice before it waits (section 5). The
  notice holds the agent id, the execution id and the signal. Pass the last
  two to `decide`. A restart during the wait sends no second notice, so a
  chat app needs no poll of `agent_status`.

### Reload the profile (issue #2658)

A run reads its profile once, at its start. A long-lived agent keeps one
run, so a new harness does not reach it. A restart does not help, because
replay reads the recorded profile. Send `Control::ReloadProfile` to give
the agent the new profile at its next op.

```rust
use std::sync::Arc;
use autumn_harvest_agent::{AgentHarness, AgentId, sqlite};
use autumn_harvest_sqlite::SqliteRuntime;

async fn reload(
    rt: &mut SqliteRuntime,
    harness: AgentHarness,
) -> Result<Vec<AgentId>, Box<dyn std::error::Error>> {
    // Register the new harness first. The reload reads it.
    sqlite::register(rt, Arc::new(harness));
    let agents = sqlite::reload_profiles(rt, "support")?;
    for id in &agents {
        sqlite::drive(rt, id).await?;
    }
    Ok(agents)
}
```

- The op reads the profile through the recorded activity `agent_profile`,
  then discovers the peers again. Replay reads both results from history.
  The op uses only the success of the discovery. The next run discovers
  the peers again.
- A good read ends the run at a checkpoint after the op. The next run reads
  the profile at its start, as each run does, and the ops that wait move to
  it. `Entity::run_with_wakes_and_checkpoints` takes that checkpoint.
- The reload op books the heartbeat and sets the search attributes with
  the profile that it read. A changed interval drops the old booking, so
  the next tick comes one new interval after the reload.
- Every other field changes at the next run, `max_ops_per_run` and the
  mandate included.
- A waiting op that does not fit the checkpoint input runs first, on the
  old profile. The checkpoint follows it.
- An active overlay applies to the new profile at each later op.
- A failed read keeps the current profile. The op adds one to `failures`
  and names the error in `last_error`. The kernel
  `profile_read::reloaded` makes the choice. Verus proves it, see
  `formal/verus/src/agent_profile_read.rs`.
- `sqlite::reload_profiles` sends the op to each running agent of a kind,
  by the workflow id prefix `<kind>/`. `postgres::reload_profiles` does the
  same by the search attribute `agent_kind`, which each op sets. So it
  skips an agent that has run no op yet. Both send the op to the live run
  only, so an ended agent stays ended. `harvest agents reload <id>` sends
  the op to one agent.
- In a rolling deploy, send the op only after every worker runs this
  release. An older worker cannot decode it, and cannot replay a run that
  holds it.
- A control op applies at once, also while the agent is paused. A held op
  runs on the new profile at the resume.

### Heartbeats and follow-ups (issue #2266)

A wake is an op in the inbox, so it never runs at the same time as a
message. `Entity::run_with_wakes` races the op signal against the next
deadline of the agent. A due wake runs before a waiting message.

| Wake | Config | Op |
|---|---|---|
| Heartbeat | `AgentProfile::heartbeat`, or `Control::SetHeartbeat` for one agent | `HeartbeatTick` |
| Follow-up | `AgentProfile::followups`, then the model calls `schedule_followup` | `FollowupDue` |

- A tick is unattended. It is read-only unless `AgentHeartbeat::allow_actions`
  is set. It can ask the harness precheck first. A silent `HEARTBEAT_OK`
  tick leaves the transcript as it was and delivers nothing.
- The next tick is due one interval after a tick ends. A late tick never
  piles up, and a tick that runs longer than its interval lets the waiting
  ops run first. `agent::wake::next_heartbeat` books it, and a tick always
  books the next one after the time it ran.
- `Control::SetHeartbeat` can only narrow the profile, because any client
  that can signal the agent can send it. A flag holds only when the
  profile heartbeat sets it. Each bound is at most the profile bound. The
  interval is at least `MIN_CUSTOM_HEARTBEAT_SECS` (60 s), or the profile
  interval when that is shorter.
- A follow-up is a deadline in the state. The chain count is state too, so
  `Followups::max_chain` holds across a checkpoint. A message from a person
  starts a new chain.
- A paused agent skips its ticks, and a booked follow-up waits. On resume,
  one due tick runs.
- `HeartbeatTick` and `FollowupDue` do not decode from a signal.
- A restart during a wait resumes the timer. A tick and its report happen
  once.

### Lifecycle (issue #2267)

**Idle.** An agent that waits for its inbox or a timer is a row in the
database. No worker must hold it in memory. A fresh worker, or a fresh
SQLite runtime, serves its next message and its next wake. With resident
workflows on, a worker can keep a waiting run as a cache. The cache is
bounded, and a worker can drop an entry at any time. See `resident.rs` in
the [module guide](architecture.md).

**Search attributes.** Each op upserts `agent_kind`, `agent_status`
(`running`, `waiting_approval`, `idle`, `paused` or `parked`),
`agent_last_active_at`, `agent_next_wake_at`, `agent_wake_reason`,
`agent_tenant`, `agent_mesh`, `agent_tokens_used`,
`agent_profile_version` and `agent_unknown_outcome`. Times are epoch milliseconds. The `filter` grammar of `GET /workflows` lists by them. The
index `idx_harvest_we_agent_wake` serves a range on `agent_next_wake_at`,
so a list of the agents due to wake reads only those agents.

**Operate.** `harvest agents` composes management routes:

| Command | Route |
|---|---|
| `harvest agents list --status idle --wakes-before <ms>` | `GET /workflows?state=RUNNING&filter=workflow_name = 'agent' AND ...` |
| `harvest agents describe <kind>/<name>` | `GET /workflows/by-id/agent/{id}/query/harvest.entity.state` |
| `harvest agents pause <id> --reason <text>` | `POST /workflows/by-id/agent/{id}/signal/harvest.entity.op` |
| `harvest agents resume <id>` | the same route, with `resume` |
| `harvest agents reload <id>` | the same route, with `reload_profile` |
| `harvest agents erase <id>` | the signal route, then `POST /workflows/{exec}/erase-payloads` for each run and each scheduled pass |
| `harvest agents profile list <kind>` | `GET /agents/{kind}/profile/versions` |
| `harvest agents profile show <kind> [--version v]` | `GET /agents/{kind}/profile`, or `GET /agents/{kind}/profile/versions/{v}` |
| `harvest agents profile diff <kind> <a> <b>` | `GET /agents/{kind}/profile/diff?a=&b=` |
| `harvest agents profile activate <kind> <v> [--expected v\|none]` | `POST /agents/{kind}/profile/activate`, after the `list` route when `--expected` is absent |
| `harvest agents profile rollback <kind>` | `POST /agents/{kind}/profile/rollback` |
| `harvest agents profile pending <kind>` | `GET /workflows?state=RUNNING&filter=workflow_name = 'agent_refine' AND attrs.refine_kind = ... AND attrs.refine_status = 'waiting_approval'` |
| `harvest agents profile approve <run>` | `POST /workflows/{run}/signal/refine_approval:{run}` |
| `harvest agents profile reject <run> [--reason text]` | the same route, with `reject` |
| `harvest agents profile edit <run> --file overlay.json` | the same route, with `edit` |
| `harvest agents answer <exec> <kind> <signal_name> --payload-json <answer>` | `POST /workflows/{id}/agent-answers/{kind}/{signal_name}` |
| `harvest agents answer --by-id <workflow_name> <workflow_id> <kind> <signal_name> --payload-file <path> [--idempotency-key <key>]` | `POST /workflows/by-id/{workflow_name}/{workflow_id}/agent-answers/{kind}/{signal_name}` |
| `harvest agents demotion clear <id> (--tool <name> \| --mcp <server> <tool> <digest> \| --all) [--reason text]` | the state query, then `POST /workflows/by-id/agent/{id}/agent-answers/demotion/tool_demotion:clear` for each entry |

**Answers (issue #2972).** `harvest agents answer` answers a wait under a
reserved signal name. The kind `approval` takes an `Approval`, such as
`{"verdict":"approve"}`. The kind `authorization` takes an
`AuthorizationAnswer`, such as `{"outcome":"connected"}`. The kind `undo`
takes an `UndoRequest`, such as `{}` (issue #3045). The route needs
the `admin` scope, or a role that names it. The `--idempotency-key` value
goes to the `?idempotency_key=` parameter. `harvest workflow signal` keeps
the generic route. For a reserved name it prints the `403` and names
`harvest agents answer`. On the workflow detail page of Vantage, an admin
answers a wait with the "Answer agent wait" form.

**Profile overlays (issue #2374).** The `profile` commands use the routes
of the overlay store. Install the store with
`HarvestPlugin::agent_overlay_store`. Without it, each route is `404`. The
SQLite plugin serves these routes on its control router, and writes their
audit rows to the Harvest file.

- `list` shows each version with its provenance and created time. The
  active version has `active: true`.
- `show` prints one overlay as JSON. `diff` prints only the parts that
  differ, each with its path and both values.
- `activate` is a compare-and-swap on the active version. Without
  `--expected`, the command reads the active version first. A `409` names
  the version that is active.
- `rollback` activates the version that was active before the current
  one. A second rollback undoes the first one. With no earlier
  activation, it exits non-zero and changes nothing. A move after its
  read, also a move away and back, makes it a `409`.
- `activate` and `rollback` need the `mutate` scope, as the
  `harvest-operator` role has. See
  [Custom roles](security-posture.md#custom-roles). A `read` role, or a
  read-only principal (`docs/operator-role.md`), gets `403`.
- Each activate and rollback request writes an audit row,
  `agent_profile.activate` or `agent_profile.rollback`. The row holds the
  kind, the operator id, and `from vN to vM`. A refused request writes a
  failed row. The audit export ships each row.
- The store logs each move with its actor, also a move from code. See
  [`docs/design/DESIGN-2374.md`](design/DESIGN-2374.md).

**Erase.** `harvest agents erase` erases an agent and prints one report.
It removes the history payloads, the entity state, the memory, the
episodes, the transcript windows, the workspace, the stream chunks and the
cost ledger rows. It does not reach the response cache (section 11), or a
`TranscriptStore` that does not implement `erase` (section 8a). The app
must clear those stores itself.

1. The agent gets `pause`, `reset_memory` and `reset_workspace`, then a
   delete. The pause holds new work and stops the ticks, so nothing writes
   the stores after the resets. The resets clear a `MemoryStore` scope, the
   episode scope, the transcript windows of the agent and every workspace
   snapshot, with the scratch files of stopped puts. See
   "Scratch files" and "A save after a reset" below for the two windows
   that stay. An agent that ended gets a new run for them,
   through `POST /workflows/agent/signal-with-start` on the queue of its
   last run. The command waits for the run to end.
2. The command compares the failure count of the final state with the
   count before the resets. A new failure sets `stores_reset: false`, and
   `stores_error` names the error.
3. The command lists each run of each life of the agent with
   `filter=workflow_name = 'agent' AND workflow_id = '<id>'`.
4. It erases each run. The erasure tombstones the payloads of history, the
   entity state and its projection, and deletes the stream chunks and the
   cost ledger rows. It cascades to each child run of a fan-out, and to
   each child consolidation pass (issue #2454).
5. It lists each consolidation pass that a schedule started, with
   `filter=workflow_name = 'agent_consolidate' AND
   attrs.agent_consolidation_of = '<id>'`, and erases each one that ended.
   A pass that still runs is a failure in the report.
6. The report sums each count over every run and child:
   `events_scrubbed`, `stream_chunks_deleted`, `ledger_rows_deleted`,
   `entity_states_scrubbed` and the rest. `episodes_erased`,
   `facts_erased`, `lessons_removed`, `memory_entries_erased` and
   `transcripts_erased` come from the final state. A `null` count means
   that the store was not reached or did not count. The agent has no
   memory scope, the transcript store cannot count, a reset failed, or
   the reset ran before the counts existed. It lists each skipped child
   and each failure.

The reset records each count in its own step before it deletes. So a
retried delete after a crash keeps the first count.

With the durable stores of the `stores` module, the erase removes the
data of the agent from each store:

- Each transcript row of the session of the agent goes.
- The memory row stays as a tombstone, with no entry and no key. It holds
  only the generation of the scope, which the clear moves on.
- The episode row stays as a tombstone. It holds the generation, the key
  of the clear and its result: the episode count and the fact hash of
  each derived fact (16 hex digits of SHA-256). It holds no episode text.
  The generation stops a pass that runs across the erase from writing its
  facts back.

A tombstone keeps its version, so a writer that read the scope before the
erase cannot write the old text back. A row that this build cannot decode
still clears. On SQLite the stores set `secure_delete`, so a delete and a
rewrite zero the freed pages. The WAL file keeps old frames until a
checkpoint. On Postgres, a dead row stays until `VACUUM`, and the WAL and
the backups keep their copies.

The spend of an erased run leaves the LLM budget and mesh budget sums.

### Mid-turn messages (issue #2265)

A message carries an `Urgency`. `sqlite::send`, `postgres::send` and the
plugin call `sqlite::agent::send` send the extra signal first, then the op. Without the module, send the signal of
`Agent::urgency_signal(&op)` to the running run, then the op.

| Urgency | Signal | Effect |
|---|---|---|
| `queue` | none | The message runs after the current op. |
| `steer` | `agent.steer` | A running segment adds the text before its next model turn. The op is then a no-op. With no op running, the op runs the message once. |
| `interrupt` | `agent.interrupt` | The current op stops. The message runs next. |

What an interrupt does to the work in flight:

| In flight | Effect |
|---|---|
| A model turn | The race cancels it. The op ends as `interrupted`. |
| A tool call whose tool opts in (`Tool::interruptible`) | The race cancels it. The call answers that it was cancelled. |
| Any other tool call | It runs to its end. No later call of the round runs. |
| An approval wait | It ends as a rejection. The tool does not run. |
| An approval notice | It runs to its end. The wait then ends at once as a rejection. |
| A readback wait at the end of the op | It runs to its end. The next op drops the interrupt. |

The race records its winner, so replay takes the same branch and asks no
model again. An interrupt that arrives while no op runs is stale, and the
next op drops it. On SQLite a running activity never sees a cancel: the
workflow takes the interrupt, and the activity result is dropped.

### Memory as state (issue #2273)

`AgentProfile::memory(AgentMemory::State)` keeps the memory blocks in
`AgentState::memory`. The workflow runs the `memory` tool itself. An edit is
part of the op, so it commits with the op snapshot. A crash replays the op,
and the edit lands once. No store and no edit key are involved.

- The system prompt of an op holds the memory as it was when the op
  started. An edit shows from the next op, so a provider prompt cache keeps
  its prefix.
- The memory lives in the entity snapshot events and in the
  `harvest_entity_state` projection. Erasure and codec rotation cover both
  (issue #2259).
- `AgentMemory::Store` keeps the `MemoryStore` of the harness for an agent
  that shares memory with other runs.

`crates/autumn-harvest-agent/examples/agent_session_entity.rs` runs a chat session
as an agent.

### Progress notes (issue #2453)

`AgentProfile::context_reset` gives each op the
[context reset](#context-reset-issue-2453). The agent keeps its notes in
`AgentState::notes`, with the flow labels of the op that saved them.

- Each op shows the notes after its input, as a `save_progress` call and its
  result. `trim_window` drops old turns, but the notes stay.
- The transcript in the state holds no copy of the notes. The first turn of
  an op with notes therefore goes in full, not as a delta.
- An op that reads the notes takes their labels, so the taint follows the
  text.
- Only a segment that may write memory gets the reset and the
  `save_progress` tool. A read-only op, a heartbeat tick, a follow-up and a
  peer message get neither, unless the segment has
  `unattended_memory_writes`. Such a segment can read untrusted data, and a
  later op with write tools reads the notes. It still reads the notes.
- A silent tick or a failed op keeps no transcript, so it changes no notes
  either.
- `Control::ClearTranscript` clears the notes too.

### Episodes and consolidation (issue #2454)

`AgentProfile::episodes` keeps an episode log for each agent of a kind. It
is off by default. It needs `AgentMemory::Store` and
`AgentHarness::episodes`. The design is in `docs/design/DESIGN-2454.md`.

```rust
use std::sync::Arc;
use autumn_harvest_agent::{
    AgentHarness, AgentMemory, AgentModel, AgentProfile, EpisodeSettings, EpisodeStore, MemoryStore,
};

fn support(
    model: Arc<dyn AgentModel>,
    cheap_model: Arc<dyn AgentModel>,
    memory_store: Arc<dyn MemoryStore>,
    episode_store: Arc<dyn EpisodeStore>,
) -> AgentHarness {
    let profile = AgentProfile::new("support")
        .memory(AgentMemory::Store)
        .episodes(EpisodeSettings::default().every(10).max_episodes(200).model("cheap"));
    AgentHarness::new(model)
        .memory(memory_store)
        .episodes(episode_store)
        .model_named("cheap", cheap_model)
        .agent(profile)
}
```

- **Episode.** At the end of an op, the activity `agent_episode_append`
  appends one episode to the scope `agent:<id>:episodes`. It holds the run
  id, the answer, the stop, the recorded time and
  the flow labels of the agent. The key is `episode:<run id>`, so a retry
  or a crash appends once. `max_text_bytes` cuts the answer. By default
  the episode keeps it whole (issue #3163).
- **Which ops.** Only a segment that keeps its transcript and may write
  memory appends, as for progress notes. A silent tick, a failed op and a
  read-only op append nothing.
- **Bound.** The log keeps `max_episodes`, 200 by default. The oldest goes
  first. The next pass reports each unconsolidated episode that an
  eviction dropped. This bound is a storage guard. Each op loads and saves
  the whole log, so a kind whose passes fail would grow it without end.
- **Pass.** The workflow `agent_consolidate` reads the oldest
  unconsolidated episodes that fit the request cap of the profile (issue
  #3163). The model request, with its instructions, fits that cap. The
  read result and the turn input each fit the activity payload cap. The
  rest wait for the next pass, and a pass always reads at least one.
  `max_pass_episodes` sets a fixed count on top. Each valid fact is kept,
  at any count or length. A pass recorded before issue #3163 keeps 32
  facts of at most 200 characters a part on replay, through the patch
  `agent_consolidate_unbounded_facts`. A model that the profile
  mandate forbids disables the pass. It checks the LLM budget and the
  budget of the agent mesh (issue #2272). It then calls the model once, and records one cost ledger call under the pass
  run. Each valid fact becomes one entry of `facts_block`:
  `<subject> <relation> <object> [episodes: <id>, ...]`.
- **Edits.** A fact has a verb: `add`, `replace` or `remove` (ADR 0020).
  No verb means `add`. The request lists each entry of `facts_block`
  whose labels are a subset of the pass labels, as `<fact id="f1">`. A
  replace or a remove names one of those ids. A remove also names the
  subject of its entry, and needs no episode. The write drops a remove of
  an entry with a label that the pass lacks, and an edit whose target is
  gone. A dropped edit consumes its episodes. The report counts it under
  `edits_dropped`, with a reason in `edit_drops`. The store runs these
  checks inside its atomic write, through `MemoryStore::apply_guarded`, on
  the live entry (issue #2912). So a label that another run adds after the
  read still stops the remove. The built-in stores close the race. The
  trait default checks a fresh read before the write, so a custom store
  keeps working, but it closes the race only when it overrides the method.
- **Reply.** The pass reads the first JSON object of the reply that holds
  a `facts` list. Text around it may hold braces (issue #2912).
- **Dates.** Each episode in the request has a UTC `date`. The pass writes
  a value that can change, such as a setting, as of that date.
- **Output cap.** The engine sets no cap on the reply of a pass. An app
  sets one with `EpisodeSettings::max_pass_output_tokens(n)` (issue #2695).
  0 sets no cap. With no cap, the provider default applies: Anthropic
  needs a wire value and gets its adapter default of 16000, and an
  OpenAI-compatible server may use a small one. A cap that cuts a reply
  makes it unparsable, so size a cap to the episodes of a pass. A reply with
  no cap can also pass the run token budget by one reply.
- **Labels.** A fact takes the labels of every episode of its pass. A
  memory store that cannot keep labels refuses a labelled fact, and the
  report counts it under `facts_refused`. The sources of a refused fact
  stay unconsolidated.
- **Trigger.** `EpisodeSettings::every(n)` runs a child pass at the `n`-th
  append since the last pass. The op waits for it. A failed pass therefore
  waits for `n` more appends, also when the log is full. A pass that
  does not write all its facts fails the op with a named error. With the
  default `ConsolidationTrigger::Schedule`, one engine schedule serves
  every agent (issue #2540). See "Scheduled passes" below. On SQLite,
  `sqlite::consolidate` or `postgres::consolidate` starts one pass.
- **Report.** A pass returns a `ConsolidationReport`. Its `stop` is
  `completed`, `nothing_to_do`, `budget_exceeded`, `invalid_reply`,
  `output_capped`, `disabled` or `reset`. A refused budget and a reply that
  does not parse write no fact and mark no episode. `output_capped` means
  the reply hit the output cap. A retry fails the same way, so read fewer
  episodes or raise the cap. A `SqliteRuntime` agent from
  `sqlite::register` checks no run budget, so a pass there always passes
  the budget check. Under `HarvestPlugin::agent`, a pass checks it on both
  backends.
- **Erase.** `Control::ResetMemory` clears the episode scope first, then the
  memory scope, then the transcript windows of the agent.
  `AgentState::episode_reset` counts the episodes and the derived facts.
  `AgentState::memory_entries_erased` counts the memory entries, and
  `AgentState::transcripts_erased` the windows. `harvest agents erase`
  reports them as `episodes_erased`, `facts_erased`,
  `memory_entries_erased` and `transcripts_erased`. A reset that history
  recorded before these counts replays with no count. `harvest agents
  erase` also erases each pass that a schedule started, by the search
  attribute `agent_consolidation_of`. A pass that runs across
  the reset writes no fact after it and ends as `reset`. The pass reads
  the memory generation, and each clear moves it on. The guarded write
  compares it in the same atomic write, so a reset between the episode
  check and the write still stops the pass (issue #2912). A pass that still
  runs is a failure in the report, so erase again after it ends.

The crate ships `InMemoryEpisodeStore`, and the durable
`stores::SqliteEpisodeStore` and `stores::PostgresEpisodeStore`. Each
durable store keeps the `EpisodeLog` of a scope as one document, so an
append and its key land in one write. A retried append after a crash
finds its key and adds nothing. Another store implements `EpisodeStore`
and calls the methods of `EpisodeLog`, so the rules are the same in every
store.

#### Scheduled passes (issue #2540)

Register one schedule for the deployment. Each firing starts the
dispatcher `agent_consolidate_all`. The design is in
`docs/design/DESIGN-2540.md`.

```rust
use std::sync::Arc;
use std::time::Duration;
use autumn_harvest::builder::HarvestBuilder;
use autumn_harvest::policy::Schedule;
use autumn_harvest::worker::DbPool;
use autumn_harvest_agent::consolidate;
use autumn_harvest_agent::consolidate_all::ConsolidateAll;
use autumn_harvest_agent::postgres::{self, Directory, PostgresAgents};
use autumn_harvest_agent::AgentHarness;

fn worker(pool: &DbPool, harness: AgentHarness) -> Result<HarvestBuilder, serde_json::Error> {
    let pg = PostgresAgents::single(pool.clone());
    let harness = harness.directory(Arc::new(Directory::new(pg)));
    let hourly = Schedule::Interval(Duration::from_secs(3_600));
    let passes = ConsolidateAll::new().max_passes(16);
    Ok(postgres::register(HarvestBuilder::new(), harness)
        .workflow_schedule(consolidate::schedule(hourly, &passes)?))
}
```

- **Agents.** The activity `agent_consolidate_due` reads each kind with
  `episodes` set and the trigger `Schedule`. It skips a kind whose pass
  cannot run, for example when the mandate forbids the pass model. It
  lists the running agents of each kind by the search attribute
  `agent_kind`, with the `AgentDirectory` of the harness.
  `postgres::Directory` and `sqlite::Directory` read the engine. With no
  directory, the read fails as `AgentDirectoryMissing`. The read takes 8
  agents at a time. A failed read of one agent counts as `unreadable`.
- **Idle agents.** The read loads the episode log of each agent. An agent
  with no pending episode gets no pass, so it costs no model call.
- **Running passes.** An agent whose pass still runs gets no second pass.
  The read finds the pass by `agent_consolidation_of`. The dispatcher waits
  for its passes, and the schedule runs one firing at a time.
- **Bound.** One firing starts at most `max_passes` passes: 16 by default,
  at most 256. The rest wait for the next firing.
- **Turn order.** An agent with no pass goes first. Then the agent whose
  last pass started first, then the oldest pending episode. So a pass that
  marks nothing, for example on a spent budget, sends its agent to the
  back, and a stuck agent cannot starve the others.
- **Report.** A firing returns a `DispatchReport` with the counts
  `listed`, `idle`, `running`, `due`, `unreadable`, `started`, `waiting`
  and `failed`, and one row for each pass. A failed pass does not stop
  the others.
- **Erase.** A dispatched pass sets `ConsolidateTask::dispatched`, so it
  publishes `agent_consolidation_of`. `harvest agents erase` erases it.
  The run of a firing keeps the agent ids and the end of each pass, but
  no episode text. Retention removes it.
- **Limits.** Each firing reads the episode log of each running agent of a
  scheduled kind, in one activity of at most 15 minutes. A pass that an
  app starts publishes its attribute at its first task, so a firing just
  before that task can start a second pass. A long pass delays the next
  firing for every agent. `postgres::Directory` reads every fleet of the
  database, so give each fleet of one database its own kind names.
- **Upgrade.** A deployment that registered the old per-agent schedule of
  `agent_consolidate` keeps it. Delete it, or that agent gets two passes.
- **Workers.** A worker with a hand-picked activity list must add
  `agent_consolidate_due` and the workflow `agent_consolidate_all`.

On SQLite, pass the same schedule to `SqliteRuntime::upsert_schedule`, and
install `sqlite::Directory::open(path)`. `sqlite::consolidate_all` and
`postgres::consolidate_all` start one firing.

### Recall eval (issue #2455)

The module `recall` measures what an agent forgets across ops. Each item
of a fixture states a fact in an early op and asks for it in its last op.
`recall::sweep` runs each item on its own agent of the config kind, one op
per session, and scores the last answer with `ExactMatch`. The report has
one row for each config and item. A failed item reads `error`, and the
other rows keep their scores.

`recall::profiles` gives four configs: `window`, `notes`, `memory` and
`episodes`.
`ReaderModel` answers only from its request, so CI proves that the eval sees
a loss. The `recall-eval` example runs the eval on Claude. The results are
in [`performance-agent-recall.md`](performance-agent-recall.md).

### Workspaces (issue #2274)

A workspace is a set of files, for example a repository checkout and notes.
It lasts across the ops of a durable agent and across restarts. Turn it on
for a kind, and install a store:

```rust
use std::sync::Arc;
use autumn_harvest::builder::HarvestBuilder;
use autumn_harvest::sandbox::SandboxRuntime;
use autumn_harvest_agent::sandbox::SandboxTool;
use autumn_harvest_agent::{
    AgentHarness, AgentModel, AgentProfile, DirWorkspaceBlobs, WorkspaceStore,
};

fn coder(
    builder: &HarvestBuilder,
    model: Arc<dyn AgentModel>,
    sandbox: Arc<SandboxRuntime>,
) -> AgentHarness {
    let store = WorkspaceStore::new(
        Arc::new(DirWorkspaceBlobs::new("/var/lib/app/workspaces")),
        builder.payload_codecs().clone(),
    );
    AgentHarness::new(model)
        .tool(SandboxTool::new(sandbox).shared())
        .workspace(store)
        .agent(AgentProfile::new("coder").workspace())
}
```

- **Outside history.** A snapshot of the files lives in a `WorkspaceBlobs`
  store, the claim-check pattern. History records only its `WorkspaceRef`:
  a SHA-256 digest, a size, a file count and a generation.
- **Content-addressed.** The digest of the plain snapshot names its
  content. A load checks the digest, so a changed blob fails loudly.
- **Generations.** The key of a snapshot is its generation and its digest.
  The agent gives each segment and each reset a generation above the last
  one, and at least the recorded time. The first generation of a life is
  also above every key and reset marker in the scope. The recorded
  activity `agent_workspace_floor` reads it. So a new life after a delete
  starts above the old keys, whatever the clock of a worker reads.
- **Encrypted.** The payload codecs of the engine encode each snapshot. An
  active AEAD key therefore encrypts it at rest.
- **Per call.** A tool that opts in with `Tool::uses_workspace` gets the
  files in `ToolContext::workspace`. `SandboxTool` opts in: it mounts every
  file and asks for each one back, so a run keeps the files it changes. A
  new file joins when the run names it in `outputs`. A file that the run
  deletes leaves the workspace. So a file that the run moves joins only
  when the run names its new path. The tool-call activity
  saves a changed workspace after a call that succeeds, and returns the new
  reference with the result. A read-only run reads the files. A call
  that changes them returns an error, and the head stays.
- **Run again on a store failure.** The tool-call activity runs once. A
  workspace store that times out or fails with a retryable error is the one
  exception. A failed open runs the call again from the same head, up to
  three times, because the tool never ran. A failed save after the tool ran
  runs it again only for a confined tool, such as a microVM sandbox with no
  network (issue #3019). Its only effect was the dropped change.
- **Not saved.** A failed save after any other tool does not run it again,
  because the tool may have acted outside the workspace. The call returns
  the tool output, led by `harness::NOT_SAVED_NOTE`: "[workspace] The file
  changes of this call were not saved; the workspace is as before the
  call." The head stays, and the outcome kind is `effect` in every mode.
  A blob that the failed save wrote stays until a later op moves the head.
- **Fenced.** A reference becomes the head only when history records the
  result that names it. A stale attempt can write a blob, but no recorded
  result names it, so it never becomes the head.
- **Labelled.** The state keeps the flow labels of the run that last moved
  the head. The files can hold what that run read, so
  `Control::ClearTranscript` keeps those labels.
- A delegated child has no workspace. A durable peer has its own.

**Size.** A snapshot holds at most 64 MiB of file content and 10,000 files
by default. Set the caps with `WorkspaceStore::max_bytes` and `max_files`. A
call that grows the workspace past a cap gets a tool error, and the head
stays as it was. The sandbox policy also bounds the files that a run can
mount. A snapshot is JSON with base64 content, and the store base64-encodes
that JSON again inside the codec envelope. A blob is therefore about 1.8
times the size of its files. A 64 MiB snapshot takes about 114 MiB.

**Retention.** A workspace keeps one snapshot: its head. The end of each op
that moved the head deletes every other snapshot of the head generation or
older, the blobs of stale attempts included. `Control::ResetWorkspace`
deletes every snapshot below its own generation, and every key in another
form. It leaves an empty marker at its generation, so a later life starts
above it. `harvest agents erase` sends it before the delete. The engine can reclaim the lease of either
activity and start a new attempt, and the old attempt can still run after a
newer op. It then deletes only older keys, so it never deletes a newer head,
also when that head has the content of an old one.
`formal/tla/AgentWorkspaceRetention.tla` checks this. Keep the blobs in a
store for workspaces only, because retention deletes the blobs of a scope
that are not newer than its head.

**Scratch files (issue #2315).** `DirWorkspaceBlobs` writes each blob to a
scratch file, `<key>.tmp-<32 hex>`, then renames it. The put syncs the file
before the rename. It syncs the folder and its parent after the rename. Until one put succeeds, it syncs every ancestor folder. A
sync error fails the put. A crash, a save timeout
or a cancel can stop a put before the rename and leave that file. The store
lists scratch names. Retention and a reset delete one by the generation of
its key, with the same rule as for keys. So a late attempt never deletes the
scratch file of a live put of a newer op. No operation deletes a scratch
file by its age.

**A save after a reset.** A reset puts its marker before it lists the
scope. After a put, a save at a generation above 0 lists the scope. When it
finds a marker above its own generation, it deletes its own key and returns
a tool error. So a stale attempt that saves after the reset of an erase
deletes its own snapshot. This holds when each store call is atomic and
visible when it returns, as on a local folder. A save at generation 0, as
in a plain `AgentTask` workspace, has no order and skips the check. Each
save costs one more `list` call.

Two windows stay. Each needs a stale attempt that a crash, a timeout or a
cancel also stops:

- The put opens its scratch file after the reset lists the scope, and
  stops before its rename. The scratch file stays.
- The put renames its key after the reset lists the scope, and the save
  stops before its own check deletes that key. The whole snapshot stays.

What stays is deleted by a later reset or retention of the scope. After an
erase, no later op runs, so it stays on disk.

### Live tokens (issue #2268)

`AgentTask::stream` (or `AgentProfile::stream` for a durable agent) streams
the answer of each model turn in two layers:

| Layer | Sent by | Carries | Stored? | A reader that reconnects gets |
|---|---|---|---|---|
| Live | the model-turn activity, with `ActivityContext::publish_progress` | `LiveEvent::Start` and `LiveEvent::Delta` | no | nothing from before |
| Durable | the workflow, with `publish_durable_progress`, after the turn | one `TurnText` per turn | yes | each finished turn once |

- A model sends live text from `AgentModel::chat_stream`. The default calls
  `chat` and sends no delta. The capstone example has a Claude adapter that
  streams.
- Small deltas join until 256 bytes wait, or until 50 ms pass and the
  provider sends its next event. A streaming adapter passes an empty piece
  at each event with no text, so text goes out while the model thinks.
- Each model call starts with `LiveEvent::Start`. A retry starts again, so a
  reader drops the text before it. On Postgres the activity envelope also
  carries the attempt. See
  [`streaming-progress.md`](streaming-progress.md#from-an-activity-issue-2268).
- `AgentHarness::live_sink` gets the live events on every backend, SQLite
  included.
- One app route gives both layers: a durable route with `.live().stream()`.
  See [durable routes](durable-routes.md#live-chunks).
- The live text is a preview. The `TurnText` and the run result are the
  answer.

### Strategies in an op

A message op can carry an `OpSample`: a `SampleStrategy`, a `ScorerRef` and
an optional concurrency. The agent then runs the op through the core of
`agent_sample` (section 20), not as one segment.

```rust
use autumn_harvest_agent::AgentOp;
use autumn_harvest_agent::sampling::{OpSample, SampleStrategy, ScorerRef};

let sample = OpSample::new(
    SampleStrategy::best_of_n(3),
    ScorerRef::deterministic("exact_match").unwrap(),
);
let op = AgentOp::message("Name a prime.").with_sample(sample);
```

- The op builds its task as a segment does. Each draw gets the
  transcript as its history, the labels of the agent and the mandate of
  the op. A peer message uses the accepted mandate.
- The mandate admits the draws first: `draws_exceeded`, then
  `fan_out_exhausted`. The sampling policy of the kind then admits the
  strategy. A refusal comes before any model call.
- A beam (section 20) checks `max_draws` against its steps only. A step
  continues the run of its beam, and the beam counts its delegations step
  by step.
- Each tier of a cascade (section 20) is a run of its own, so it counts as
  one delegation, as a draw of best-of-N or of a vote does.
  `OpSample::vote` runs a vote (section 26), which needs no scorer. A cascade peer op checks
  the tier models against the accepted mandate, not the model of the
  profile. It skips each forbidden tier. With no tier left, it ends with
  `no_accepted_draw`.
- A refused or failed op is a failed op. The transcript stays as it was,
  and the next op runs. A peer gets a mandate refusal in
  `PeerReply::refusal`, and any other error in `PeerReply::error`.
- The selected draw gives the answer and the new transcript. The tokens and
  the labels of each draw go into the state, selected or not.
- A mesh budget that refuses a draw parks the agent until the period
  ends, as for a segment. When no draw spent a token, a message from a
  person waits first in line. Else the op answers with the draws that ran.
- With no accepted draw, the op fails with `no_accepted_draw`.
- A judge model must be in `Mandate::models`, else the op gets
  `model_forbidden`. A judge call does not check the mesh budget before
  the call. Its tokens count after it.
- A transcript over the workflow input cap fails the op before any draw,
  because each draw carries the transcript.
- A steer message with a strategy runs as its own op. An interrupt, a
  pause or a delete does not stop the draws of a running strategy op.
- With `AgentProfile::stream`, the op publishes the selected answer once
  on the durable stream of the agent. A draw streams nothing.
- A draw has no memory tool, no workspace, no follow-ups and no context
  reset. It reads the state memory in its system prompt and the progress
  notes in its window. It changes neither.
- A worker that predates `OpSample` drops the field and runs a plain
  segment. Upgrade every worker before a client sends a strategy op.

The design is in [`DESIGN-2449.md`](design/DESIGN-2449.md).

### A strategy through `delegate` (issue #2610)

A delegating model can ask a durable peer for a strategy. The `delegate`
tool takes an optional `sample` argument, an `OpSample`. The peer runs the
message as a strategy op. The caller reads the selected answer as the
tool result. [`agent-mesh.md` section 13](agent-mesh.md#13-durable-peers-issue-2269)
shows the call.

- The draw cap of a call is the smaller of the caller `max_draws` and
  the `Peer::max_draws` of the peer role. With neither, the call admits
  one draw. An operator opts in to more draws with either cap.
- The tool shows `sample` only when a durable peer has a cap of 2 or
  more.
- The usual delegation checks run first. Then the caller checks the draws
  before it sends anything: `draws_exceeded`, then `fan_out_exhausted`.
  The delegation takes one unit of `max_delegations`, and each draw takes
  one more once the message is out. A beam checks `max_draws` only.
- The receiver checks its accepted mandate and its sampling policy again.
- An inline peer refuses a strategy with `strategy_needs_durable_peer`.
  An inline peer is a role, not a kind, so no sampling policy covers it.
- `DelegationRecord::draws` keeps the draw units that the caller counted.
- A receiver decodes the envelope mandate strictly. An unknown key fails
  the op, so the receiver never drops a cap that a newer sender adds.

The design is in [`DESIGN-2610.md`](design/DESIGN-2610.md).

### Profile overlays (issue #2372)

An activated overlay changes the next op only, because each op reads it
through a recorded activity and keeps that read to its end.

```rust
use std::path::Path;
use std::sync::Arc;
use autumn_harvest_agent::{AgentHarness, SqliteOverlayStore};

fn with_overlays(db: &Path, base: AgentHarness) -> Result<AgentHarness, Box<dyn std::error::Error>> {
    let store = Arc::new(SqliteOverlayStore::open(db, Arc::new(base.clone()))?);
    Ok(base.overlay_store(store))
}
```

- The run reads its profile through `agent_profile`. With a store, the
  result sets `overlay_store`, and each op that runs a segment also calls
  `agent_profile_overlay` with the run profile. That result holds the
  run profile with the overlay applied, and its `overlay_version`. Replay
  reads both results from history.
- The version must still validate under the current harness profile.
  Then it applies to the run profile under the run ceilings. The op takes
  only the fields that an overlay can set. The mandate, the peers and the heartbeat stay those of the
  run, so a deploy still changes the next run only. A
  `Control::ReloadProfile` ends the run, so the next run reads them (see
  "Reload the profile").
- With no store, the op schedules no read. With no active version, the
  read records `overlay_version: None`, and the op runs on the run
  profile.
- A version that `overlay::apply` refuses fails the op. `last_error` names
  the version, and no model call runs. The agent never runs bare in its
  place. A deploy that removes a model or lowers a bound refuses an old
  version in this way.
- A heartbeat sets its own bounds and model for a tick. They take
  precedence over the overlay, as they do over the profile.
- `AgentState::profile_version` keeps the version of the last op that read
  one. Each op upserts it as `agent_profile_version`, for example `"v2"`.
  `filter=attrs.agent_profile_version = 'v2'` lists the agents whose last op
  ran on version 2.
- Install the store on every worker, and only after every worker runs
  this version. An older worker cannot replay a history that holds an op
  read. On a worker with no store, the op read fails and retries. See
  `docs/design/DESIGN-2372.md`.

#### The store in a replicated fleet database

`SqliteOverlayStore::open` keeps one connection with the default
`wal_autocheckpoint`. A fleet database that ships its WAL to a replica
needs two rules: only the replicator checkpoints, and the replicator
connection closes last. So open the store on a connection factory:

```rust
use std::path::PathBuf;
use std::sync::Arc;
use autumn_harvest_agent::{AgentHarness, SqliteConnector, SqliteOverlayStore};

fn with_fleet_overlays(db: PathBuf, base: AgentHarness) -> Result<AgentHarness, Box<dyn std::error::Error>> {
    let connect: SqliteConnector = Arc::new(move || {
        let conn = rusqlite::Connection::open(&db)?;
        conn.execute_batch("PRAGMA busy_timeout = 5000; PRAGMA wal_autocheckpoint = 0;")?;
        Ok(conn)
    });
    let store = Arc::new(SqliteOverlayStore::with_connector(connect, Arc::new(base.clone()))?);
    Ok(base.overlay_store(store))
}
```

- The store applies its schema through the factory.
- Each call opens one connection and drops it after the call. The store
  keeps no connection between calls, and runs one call at a time.
- The store sets `foreign_keys = ON` and no other pragma. Set the pragmas
  of the fleet in the factory.
- A store connection does not checkpoint when it closes, also when it
  closes last.
- Open a connection only while another connection of the app stays open,
  such as the replicator connection. Then a store connection never closes
  last.
- Set `busy_timeout` in the factory. With none, a call fails at once on a
  busy file.
- Use the `rusqlite` version of `autumn-harvest-sqlite`, so the
  `Connection` types match.
- Each call must open the same database. A new in-memory database on each
  call has no tables.
- The guards of the tables do not change. See
  `docs/design/DESIGN-2656.md`.

### Tool guidance and skills (issue #2373)

A profile and a task can carry two text parts. A profile overlay can set
both. See `docs/design/DESIGN-2373.md`.

```rust
use autumn_harvest_agent::{AgentProfile, SkillText};

let profile = AgentProfile::new("support")
    .tool_guidance("lookup", "Look up an order by its id. Never guess an id.")
    .skill("refund", SkillText::new("Pay a refund.", "Check the order first. ..."));
```

- **Tool guidance.** The text replaces the description of an app tool in
  the definition that the model sees. The name, the schema, the effect and
  the policy stay. A built-in tool keeps its own text. `overlay::apply`
  refuses a key that names no app tool with `OverlayError::UnknownTool`.
- **Skills.** The system prompt lists each name and one-line summary under
  `## Skills`. It never holds a body. The model gets the `load_skill` tool,
  with `ToolEffect::ReadOnly`. A call is an ordinary `agent_tool_call`, so
  history records the body and replay reads it from there. The body is cut
  like any tool result.
- A run with no skills offers no `load_skill` tool. A call to it is an
  unknown tool. The harness never shows an app tool with that name.
- A skill name follows the agent name rules. A summary is one line with no
  control character. Each segment checks the skills first, so a bad skill
  fails the run or the op before any model call.
- No count, summary length or body size is fixed (issue #3163). The list
  takes at most a quarter of the request cap. Over that budget it cuts
  back in steps: later skills show their name only, then the rest are left
  out. A last line counts what the list left out. A `load_skill` call cuts
  the body to its room in the request. An overlay store keeps any size of
  overlay. The engine payload caps bound what one run records.
- The mandate tool allowlist does not need to name `load_skill`.
- `eval::evaluate` treats a `load_skill` call as any tool call. A recorded
  call takes its recorded body. A new call gets the stub and counts in
  `stubbed_tool_calls`.
- Upgrade every worker before a profile or a task carries skills. An old
  worker does not know the reserved name.
- A delegated child gets neither part. Its peer has its own prompt.

## 16. Propose an overlay (issue #2379)

The refine loop (epic #2369) needs candidate overlays. A proposer writes
one from the evidence of recorded runs. There are two dimensions:

- **INV** edits how the agent works, independent of the subject.
- **DOM** edits what a practitioner in the domain knows.

An app implements `OverlayProposer` for its provider, as it does
`AgentModel`. `ModelProposer` implements it over any `AgentModel`, with
the default INV and DOM templates. `ModelProposer::template` replaces one.
Install the proposer with `AgentHarness::proposer`.

```rust
use std::sync::Arc;
use autumn_harvest_agent::{AgentHarness, AgentModel, ModelProposer};

fn refining(client: Arc<dyn AgentModel>) -> AgentHarness {
    AgentHarness::new(Arc::clone(&client)).proposer(Arc::new(ModelProposer::new(client)))
}
```

The activity `agent_refine_propose` runs one stage. Its input is a
`ProposeRequest`: the dimension, the evidence, the base profile, the
current overlay, the ceilings of the run and the attempt count. The
current overlay must apply under the ceilings. The activity asks the
proposer once per attempt. The proposer reads the base profile and the
ceilings too. It checks each reply with
`overlay::apply` under the ceilings. It returns one `Stage`:

| Outcome | Meaning |
|---|---|
| `Proposed(overlay)` | A valid overlay that differs from `current`. |
| `KeptBase` | A valid overlay that gives the profile of `current`. It is not a candidate. |
| `FellBack { error }` | No attempt was valid. The stage inherits `current`. `error` is the last rejection. |

- `ProposalAttempts` is from 1 to 8. The default is 2.
  `RefinePolicy::proposal_attempts` (#2394) sets it.
- The next attempt gets the last rejection, so the model can fix it.
- A reply that does not decode, is above the ceilings or is above the
  result cap is invalid. So is an attempt over
  `AgentHarness::proposer_timeout` (at most 13 minutes).
- A retryable proposer error (`RateLimited`, `Transport`, `Unavailable`)
  fails the activity. The engine retries the whole stage. `Config`,
  `Authentication` and `Budget` fail it for good. Any other error spends
  one attempt.
- Each ceiling key is required in JSON. Only an explicit `null` sets no
  limit.
- The proposed text is model output. Treat it as untrusted until the
  adoption gate (#2381) accepts it.
- The retries run inside the activity. So one stage is one recorded
  result. A crash before the result runs the stage again from attempt 1.
  Replay reads the result and asks no proposer. On Postgres, a lost
  worker holds the stage until its 2-hour `start_to_close` ends.

The default templates adapt Harness² text under Apache-2.0. See
`crates/autumn-harvest-agent/NOTICE`. The design is in
[`DESIGN-2379.md`](design/DESIGN-2379.md).

## 17. Score a run (issue #2441)

A `Scorer` checks one run and returns a `Verdict`. A verdict is
`Score(FiniteF64)` or `Reject(reason)`. A higher score is better. A score
comes from a verifier: a pure check, a test run or a judge model.
`ChatResponse` has no log-probabilities, so the crate does not use them.

Install each scorer under its id. A later scorer with the same id replaces
the earlier one.

```rust
use std::sync::Arc;
use autumn_harvest_agent::{AgentHarness, AgentModel, ExactMatch, JsonSchema};
use serde_json::Value;

fn scored(client: Arc<dyn AgentModel>, schema: Value) -> AgentHarness {
    AgentHarness::new(client)
        .scorer(Arc::new(ExactMatch::new("Paris")))
        .scorer(Arc::new(JsonSchema::new(schema)))
}
```

The activity `agent_score` takes a `ScoreRequest`: a scorer id and a
`ScoreInput`. The input holds the task input, the final answer, the stop
reason and the tool results of the run. `ScoreInput::from_run` builds it
from an `AgentTask` and its `AgentReport`. The activity returns the
verdict. History records it, so replay never calls the scorer again.

- `FiniteF64` refuses NaN and both infinities. It stores `-0.0` as `0.0`.
  `Verdict::score` refuses a non-finite value with `ErrorKind::Decode`, and
  that fails the activity for good.
- `Verdict::reject` cuts a reason to `MAX_REJECT_REASON_BYTES`. The
  activity cuts a longer reason and a long error message too.
- An unknown scorer id fails the activity as `ScorerMissing`. A retryable
  scorer error retries the activity with backoff.
- `AgentHarness::score_timeout` bounds one score, judge calls included. The
  default and the highest value is 13 minutes, below the 15-minute
  `start_to_close`. A score past it fails as a retryable `Unavailable`.
- A verdict encodes as `{"score": 0.5}` or `{"reject": "reason"}`.

**Built-in scorers.** `ExactMatch` compares the trimmed answer with the
trimmed expected text. `ExactMatch::new(text)` checks one fixed target.
`ExactMatch::per_item()` reads `ScoreInput::expected`, and rejects an
input with none. `JsonSchema` reads the answer as JSON, with or
without a Markdown code fence, and checks it with the engine schema check.
That check covers a subset of JSON Schema: see
`autumn_harvest::info::validate_against_schema`. Each gives `Score(1.0)` on
a match. Each rejects a miss, and a run that did not stop as `completed`.
`with_id` renames one, so a harness can keep two.

**A judge scorer.** A judge is an app scorer that asks a model. It calls
`ScoreContext::chat` with a harness model name, not the model itself.
That call:

1. checks the LLM budget of the run (issue #1997), before the model call;
2. calls the model under `AgentHarness::model_timeout`;
3. keeps one cost ledger call (issue #1996).

The activity records each ledger call under the run that scores, so a
strategy run owns the tokens of its judge. A budget refusal fails the
activity with `LlmBudgetExceeded`, also when the scorer hides the error.
A `SqliteRuntime` agent from `sqlite::register` checks no run budget, so
there the check passes. Under `HarvestPlugin::agent`, the call checks it on
both backends.

A failed attempt writes no ledger row on either backend. So an error after
a paid judge call fails the activity for good, and no retry pays again
unseen. Return a reject for a judge reply that does not parse. The budget
sums committed rows only, so the judge calls of one attempt see the spend
from before that attempt.

A judge reads untrusted text: the answer of the run. Treat its reply as
data. Clamp a judge score to a fixed range, so one reply such as `1e308`
cannot rule `select`. Do not put a reject reason back into a prompt as an
instruction. `ScoreContext::unmetered` builds a context with no budget
check and no ledger record, for a test of a scorer.

**Select a draw.** `select(&[(DrawId, Verdict)])` picks the draw with the
highest score. A tie goes to the lowest draw id. A reject never beats a
score. The result is `None` only when every verdict is a reject, or when
the list is empty. The order of the list does not change the result.

`select` maps each score to an `i64` order key, the key of
`f64::total_cmp`. The kernel `best_draw` then works on integers.
`formal/verus/src/agent_select.rs` proves its three properties. It also
proves that the key keeps the order of the bits. A proptest checks that the
key keeps the order of the scores. The design is in
[`DESIGN-2441.md`](design/DESIGN-2441.md).

## 18. The refine policy (issue #2394)

An operator decides what the refine loop may do. Each agent kind has a
`RefinePolicy`. The overlay store holds it, next to the overlay versions.
A kind with no stored policy uses every default. The defaults never let
an overlay go live without a person. A change takes effect at the next
read, with no restart: the next op, or the next refine run.

Today the store enforces `ceilings`, `auto_adopt.parts` and
`auto_adopt.max_per_day`. The refine workflow reads `ceilings`,
`probe_effects` and `proposal_attempts` (section 22). The adoption gate
reads `auto_adopt` and `approval_timeout` (section 23). The lesson library
reads `lessons.max_entries` at each write (section 24).

| Setting | Meaning | Default | Range |
|---|---|---|---|
| `auto_adopt.parts` | The overlay parts that may go live without a person: `system`, `guardrails`, `tool_guidance`, `skills`, `model`, `bounds` (the three `max_*` fields), `read_only`. | `[]`, so every overlay waits | Any subset |
| `auto_adopt.max_per_day` | The cap of auto adoptions in one UTC day. | `1` | `0` to `1000`, or `"unlimited"` |
| `approval_timeout` | How long the adoption gate waits. | `"7d"` | `"1m"` to `"90d"`, as `<n><s\|m\|h\|d>` |
| `probe_effects` | The `ToolEffect`s that a live probe may run. | `["read_only"]` | Any subset of `read_only`, `internal`, `write`, `external` |
| `ceilings.max_steps`, `ceilings.max_total_tokens`, `ceilings.max_output_tokens` | The highest bound that an overlay may set. `null` is the profile value. | `null` each, so an overlay can only narrow | `1` or more |
| `ceilings.models` | The models that an overlay may name. `null` is the profile model. | `null` | 1 to 64 names |
| `proposal_attempts` | The attempts of each proposer stage before it inherits. | `2` | `1` to `8` |
| `lessons.max_entries` | The size of the lesson library. | `64` | `1` to `4096` |

```sh
harvest agents profile policy support show
harvest agents profile policy support set --auto-adopt-parts system --max-per-day 3
harvest agents profile policy support set --max-steps 40 --probe-effects read_only,internal
harvest agents profile policy support history
harvest agents profile policy support reset
```

- **Who sets it.** Only an operator. The store refuses a refine or an
  auto actor. `PUT /agents/{kind}/profile/policy` and
  `POST .../policy/reset` are `Mutating`, so a read role gets `403`.
- **Compare-and-swap.** A set sends `expected_revision`. A stale one is a
  `409`. `set` with flags reads the policy, changes only the named keys
  and sends the revision that it read.
- **Audit.** Each set and reset adds one row to the store log, with the
  old and the new policy. `GET .../policy/changes` lists them. Each one
  also writes an `agent_profile.policy_set` or
  `agent_profile.policy_reset` audit row. `error_summary` names each
  changed key with its old and new value. The settings that widen the gate
  come first. A list shows the names that it adds and removes. A summary
  over 512 bytes ends with a mark that names its revision.
- **No self-widening.** A `ProfileOverlay` and an `AgentOp` refuse each
  policy key when they decode. A `ProposeRequest` refuses each one except
  `ceilings`, which holds the resolved ceilings of the recorded read. An
  unknown key in a policy also fails, so an old worker never drops a new
  setting.
- **One read per run.** A refine run calls `read_refine_policy` once. The
  activity `agent_refine_policy` records the policy. A replay reads the
  record. A change during the run never widens that run. A narrowing
  reaches its adoption at once, because the store also checks its current
  policy.
- **Ceilings.** The store validator and the op read apply each
  overlay under `policy.ceilings.resolve(profile)`. The op read takes the
  policy in the same recorded activity. A raised ceiling lets an overlay
  pass the profile bound. A lowered one fails the next op of a version
  that no longer fits, and no model runs.
- **Auto adoption.** `ProfileOverlayStore::auto_adopt` enforces the
  gate. A candidate goes live only when each changed part is in
  `auto_adopt.parts` of the run policy and of the current stored policy,
  and the stricter daily cap allows it. One transaction puts the version
  as `auto:<run>`, counts the auto moves of the UTC day of the store clock
  and moves the pointer. Set the clock with `with_clock`. `put`,
  `activate` and `rollback` refuse an `auto` actor. `refine::adopt` wraps
  the call. Otherwise the candidate is put as `refine:<run>` and waits. A
  wait on the cap writes a `harvest.audit` tracing event that names the
  cap. An unchanged candidate stores nothing.

| `refine_status` | Meaning |
|---|---|
| `auto_adopted` | The candidate went live without a person. |
| `awaiting_approval` | The candidate waits, with the reason. |
| `unchanged` | The candidate changes no part. |
| `held_back` | The held-out check did not keep the candidate (section 22). |
| `timed_out` | The adoption gate waited for `approval_timeout`. It will use `RefinePolicy::gate_state`. |

- **Probes.** `eval::live_probe` takes the set of `probe_effects` (issue
  #2378). The tool-call activity of the probe refuses any other effect. A
  policy cannot change that. `RefinePolicy::probe_rules()` returns the same
  set as `ToolRules`, for an app that also wants it in the policy. An
  unknown tool is denied.
- **Rollback.** `rollback` after an auto adoption restores the version
  before it, as after any activation.

`formal/verus/src/refine_policy.rs` proves that the default never adopts
and that an empty change never adopts. `formal/verus/src/overlay_log.rs`
proves that the auto moves of a day never pass the cap. The design is in [`DESIGN-2394.md`](design/DESIGN-2394.md). The rule is in
[ADR 0014](adr/0014-operator-refine-policy.md).

## 19. Sampling policy (issue #2439)

Each sampling strategy runs more than one draw. A draw can call
tools. An operator sets the limits of each agent kind in one
`SamplingPolicy`. A missing policy means every default, and each default
is the safe value.

| Setting | Meaning | Default |
|---|---|---|
| `strategies` | The strategies that the kind may use: `best_of_n`, `rejection`, `vote`, `cascade`, `beam` | none, so each strategy run is refused and each run is a single draw |
| `max_draws` | The most draws of one strategy run, across all rounds. 1 to 256. | 1 |
| `max_concurrent_draws` | The most draws that run at the same time. 1 to `MAX_PARALLEL_CHILDREN` (16). | 1 |
| `draw_effects` | The `ToolEffect`s that a draw may run | `[read_only]` |
| `scorers` | The scorer ids that the kind may use: `deterministic`, or `{"only": [ids]}` | `deterministic`: each scorer that calls no model |
| `judge_models` | The models that a judge scorer may call | none |
| `max_answer_retries` | The cap of the answer check (section 21). 0 to 16. | 0 |
| `cascade_models` | The harness models that a cascade tier may name (section 20) | none, so each cascade is refused |

An unknown key fails the decode. So an older worker never drops a setting
that a newer worker recorded. The run of that older worker fails closed,
with the non-retryable error `SamplingPolicyInvalid`.

### Who sets it

Only an operator. The routes are `PUT` and `DELETE`
`/admin/agents/{kind}/sampling-policy`, and both need the operator role.
Without it, the call returns 403 and nothing changes. `GET` reads the
policy and its newest audit rows. On the SQLite plugin, the policy and
both audit trails live in the control Harvest file.

```sh
harvest agents sampling policy researcher show
harvest agents sampling policy researcher set --strategies best_of_n --max-draws 4 --max-concurrent-draws 2
harvest agents sampling policy researcher reset
```

`set` replaces the whole policy. A setting that you leave out takes its
default. Each set and reset writes a row to `harvest_agent_policy_audit`
with the old and new policy, in the transaction of the change. The HTTP
call also writes a `harvest_audit_log` row.

Install a store with `AgentHarness::sampling_policies`. The stores are
`InMemorySamplingPolicyStore`, `SqliteSamplingPolicyStore` (feature
`sqlite`) and `PostgresSamplingPolicyStore` (feature `postgres`). Each
read sends one query, so a change reaches the next strategy run of every
process, with no restart. A harness with no store reads every default.

### What a strategy run does

`agent_draws` takes a `DrawsInput`: the kind, the input text, the
strategy, the draw count, an optional concurrency and an optional scorer.
It holds no task.

1. It reads the `AgentProfile` of the kind, in the recorded activity
   `agent_profile`. A kind with no profile is refused. The profile builds
   the task of each draw, so a caller cannot borrow the policy of a kind
   for a task of its own.
2. It reads the policy once, in the recorded activity
   `agent_sampling_policy`. Replay reads the record, so a change during
   the run does not reach it.
3. `sampling::admit` checks the strategy, the draw count, the
   concurrency, the scorer and the judge model, in that order. A request
   over the policy fails with `sampling refused (<code>)` before any model
   call. The codes are the variants of `sampling::Refusal`.
4. It runs the draws as child `agent_loop` runs, in waves of at most the
   admitted concurrency. A wave starts when the wave before it ends.

Each draw sets `AgentTask::allowed_effects` to `draw_effects` met with
the effects of its profile. The decision phase denies a tool of any other
effect, and the tool-call activity checks it again. So a draw never gets
wider effects than a single run of its kind.

- A draw is read-only unless its effects hold `write` or `external`.
- An inline child of a draw keeps the effect set. A delegation from a draw
  to a durable peer is refused.
- A draw runs its delegations one at a time, so the open model calls stay
  within the concurrency of the run.
- A draw has no memory, no workspace, no follow-ups and no delivery. It
  has no context reset unless `internal` is allowed, because
  `save_progress` is `internal`.
- Each wave is one `run_draws` batch (section 11). Draw `n` has the draw
  id `n`, so N draws are N samples, not one cached answer.

`agent_draws` returns each draw report. An engine failure of a draw fails
the run. `agent_draws` refuses `cascade` with `sample_only`, because only
`agent_sample` asks a model per tier. `agent_sample` (section 20) scores the draws and selects one.

### Upgrade every worker first

A worker that predates `allowed_effects` drops it. The read-only fallback
stops a write on such a worker, but not an `internal` tool. Upgrade every
worker before you give a kind a strategy. Do not roll back past this
release while a strategy run is in flight.

### A run never carries a policy

`AgentTask`, `AgentOp` and `DrawsInput` fail to decode when they carry a
key from `sampling::SAMPLING_POLICY_FIELDS`. `AgentOp` also refuses each
refine policy key (section 18). Any other unknown key of `AgentTask` and
`AgentOp` still decodes, as before. So a client cannot widen its own
policy.

The design is in [`DESIGN-2439.md`](design/DESIGN-2439.md).

## 20. Best-of-N and rejection sampling (issue #2443)

`agent_sample` runs a task many times, scores each draw and keeps the
best. Each draw is a child `agent_loop` run with the run id `{root}:s{n}`.
History records the end of each draw and each verdict. So a crash costs
only the draws in flight, and replay never calls a scorer again.

```rust
use autumn_harvest_agent::ExactMatch;
use autumn_harvest_agent::sampling::{SampleInput, SampleStrategy, ScorerRef};

// The policy of `researcher` must list `best_of_n`, with `max_draws >= 3`.

let input = SampleInput::new(
    "researcher",
    "Name a prime.",
    SampleStrategy::best_of_n(3),
    ScorerRef::deterministic(ExactMatch::ID).unwrap(),
)
.max_total_tokens(20_000);
// SQLite: autumn_harvest_agent::sqlite::start_sample(&mut rt, &input)
```

| Strategy | What it does |
|---|---|
| `single` | Runs one draw and scores it. The policy needs no strategy for it, because the default policy makes each run a single draw. The concurrency and the scorer checks still apply. |
| `best_of_n { n }` | Runs `n` draws, scores each, and selects with `select` (section 17). A tie goes to the lowest draw id. |
| `rejection { max_attempts, threshold }` | Runs draws until one scores at or above `threshold`, up to `max_attempts` draws. It runs one draw at a time unless the input asks for more. It stops after the wave that holds the pass. |
| `vote { n, key }` | Keys each answer, and selects the most common key. It needs no scorer. See section 26. |
| `cascade { tiers }` | Asks each tier in order, one draw per tier, and stops at the first answer at or above the threshold of its tier. See "Model cascade" below. |

The run reads the profile and the sampling policy of the kind once each,
as `agent_draws` does (section 19). In a run that starts after this
release, a profile mandate admits the draws first, as for a strategy op
(section 15). The policy admits the strategy, the
draw count (`n` or `max_attempts`), the concurrency and the scorer of
best-of-N and rejection. Each
draw gets `draw_effects`, so with the default `[read_only]` a draw that
calls a `write` tool gets a refusal, and the tool body never runs.

### The budget

The draws share one token budget: the `max_total_tokens` of the profile,
narrowed by the `max_total_tokens` of the input. The run starts each wave
with the tokens that are left. `sample_step` keeps a wave no wider than
the tokens left, and draw `i` gets the cap `sibling_cap(left, width, i)`.
The spend of each draw and of its judge calls counts.

The run starts no more draws when no token is left, when a draw ends
`budget_exceeded`, or when the LLM budget refuses a judge call. It then
selects among the draws that it has, and sets `stopped` to
`budget_exceeded`. The loop checks a token cap between model calls. So
each draw of the last wave can pass its share by one call.

A failed score does not fail the run. The draw gets a reject that names
the error, the run starts no more draws, and `stopped` is
`score_failed`.

### Scores and judges

The `agent_sample_score` activity scores each draw. It is `agent_score`,
but it also returns the tokens and the cost of the judge calls. A draw
that failed, or that a budget stopped, gets a reject and no score call.
The run cuts each tool result of a score input to 16 KiB.

`SampleInput::expected` sets the expected answer of the run. Each score
input carries it in `ScoreInput::expected`. Only `ExactMatch::per_item()`
reads it. `ExactMatch::new(text)` keeps its own text, so a caller cannot
change the target of an operator scorer.

`SampleInput::brief` drops the transcript of the selected draw from the
report. The answer stays. `SampleReport::refused` is `true` when an LLM
budget refused a model call or a judge call. A spent token cap does not
set it. `SampleReport::overlay_version` names the overlay of the profile
that built the draws.

A judge call may name only the judge model of the input `ScorerRef`,
which the policy admitted. So the scorer must name that model, and `None`
fails. A call to any other model fails with `ErrorKind::Config`, and the
model is not called.

### The report

`SampleReport` holds:

- `outcome`: `selected { draw }`; `escalated { draw }` when no tier of a
  cascade accepted; or `no_accepted_draw` when no draw passed;
- `selected`: the `AgentReport` of the selected draw;
- `stopped`: `completed`, `accepted` (a rejection or cascade run found a
  pass), `budget_exceeded`, `score_failed`, `settled` (a vote leader
  cannot lose) or `rounds_exhausted` (a beam run ended its last round with
  a live beam);
- `attempts`: the draws that ran;
- `draws`: for each draw, its stop, verdict, usage and cost. The usage and
  the cost include the judge calls of the draw. A cascade draw also holds
  the `model` of its tier, and a vote draw its key (section 26);
- `skipped`: each cascade tier whose model the mandate forbids, with its
  refusal;
- `tally`: for a vote, the votes of each key, the winner first;
- `usage` and `cost_usd_micros`: the totals. They equal the cost ledger
  rows of the run tree.
- `flow_labels`: the labels of each draw, selected or not.

Each `ModelTurn` carries the cost that the ledger recorded for it, and
`AgentReport::cost_usd_micros` sums it, as `usage` sums the tokens.

The design is in [`DESIGN-2443.md`](design/DESIGN-2443.md).

### Model cascade (issue #2445)

A cascade asks a cheap model first and scores the answer. It asks a
stronger model only when the score is below the threshold of the tier.

```rust
use autumn_harvest_agent::sampling::{SampleInput, SampleStrategy, ScorerRef, Tier};
use autumn_harvest_agent::{ExactMatch, FiniteF64};

// The policy of `researcher` must list `cascade`, with `max_draws >= 2`
// and `cascade_models` of `["cheap", "strong"]`. The harness adds both
// models with `AgentHarness::model_named`.

let input = SampleInput::new(
    "researcher",
    "Name a prime.",
    SampleStrategy::cascade([
        Tier::new("cheap", FiniteF64::new(0.5).unwrap()),
        Tier::new("strong", FiniteF64::new(0.8).unwrap()),
    ]),
    ScorerRef::deterministic(ExactMatch::ID).unwrap(),
);
// SQLite: autumn_harvest_agent::sqlite::start_sample(&mut rt, &input)
```

```sh
harvest agents sampling policy researcher set --strategies cascade --max-draws 2 --cascade-models cheap,strong
```

The run asks the tiers in order, one draw per tier. Tier `i` is draw `i`.

1. The policy admits the strategy, the tier count as the draw count, and
   the scorer. `cascade_models` must list each tier model. A miss fails
   the run with `sampling refused (tier_model_not_allowed)` before any
   model call.
2. A cascade runs one tier at a time. A `concurrency` above 1 fails with
   `too_many_concurrent_draws`, after the checks of step 1.
3. When the mandate of the profile does not allow the model of a tier
   (`Mandate::allows_model`), the run skips the tier, and the next tier
   runs. `skipped` names each such tier with the refusal `not_permitted`,
   as `{"tier": 0, "model": "cheap", "refusal": {"refusal":
   "not_permitted"}}`.
4. The run stops at the first tier whose score is at or above its
   threshold. The outcome is `selected`, and `stopped` is `accepted`.
5. A tier that fails gets a reject, and the next tier runs.
6. When no tier accepts, `select` picks the best score among the tiers that
   ran. The outcome is `escalated`. With each tier rejected, it is
   `no_accepted_draw`.
7. A budget stop or a failed score can end the run before the last tier.
   The outcome is then `escalated` when a tier has a score. `stopped`
   gives the reason, so check it before you deliver the answer.

The tiers share the token budget. Each tier gets the tokens that are
left. Each tier is a child run, and history records each score. So a
crash after tier 1 resumes at tier 2, and never asks tier 1 again.

#### The ledger rows

Each tier asks its own harness model, so each ledger row holds the model
id of its tier. Say that `cheap` has the model id `cheap-v1` at 1
micro-dollar per token, and `strong` has `strong-v1` at 20. The cheap
answer scores 0.3, under 0.5. The strong answer scores 0.95, at or above
0.8. The run writes these rows:

| `model` | `activity_name` | Tokens | `cost_usd_micros` |
|---|---|---|---|
| `cheap-v1` | `agent_model_turn` | 5 | 5 |
| `strong-v1` | `agent_model_turn` | 7 | 140 |

`draws[0].model` is `cheap` and `draws[1].model` is `strong`. Each draw
cost equals its row, and `cost_usd_micros` of the report is 145. When the
cheap answer accepts, the ledger holds only the first row. The test
`the_ledger_has_one_row_per_tier_with_its_model_id` checks these rows.

The design is in [`DESIGN-2445.md`](design/DESIGN-2445.md).

### Beam search

Best-of-N scores whole runs. Beam search scores each model turn, so a
path that goes wrong at step 2 stops there.

```rust
use autumn_harvest_agent::sampling::{SampleInput, SampleStrategy, ScorerRef};

// The policy of `researcher` must list `beam`, with
// `max_draws >= width × expansion × max_rounds`, here 12.

let input = SampleInput::new(
    "researcher",
    "Find the path.",
    SampleStrategy::beam(2, 2, 3),
    ScorerRef::deterministic("path_score").unwrap(),
);
// SQLite: autumn_harvest_agent::sqlite::start_sample(&mut rt, &input)
```

| Field | What it does |
|---|---|
| `width` | The most beams that a round keeps. The run stops when `width` beams are complete. |
| `expansion` | The model turns that each live beam gets in a round. |
| `max_rounds` | The most rounds. |

A beam is a transcript. Round 0 has one beam: the user message. Each
round expands each live beam `expansion` times. Each expansion is a step:
a child `agent_loop` run with `AgentTask::beam_step` set. A step sends
its beam as `history`, asks for one model turn, and runs the tool round
that the turn asks for. A tool round ends the step with `step_ended`. A
final answer ends it with `completed`. So a kept beam pays for its new
turn only. Its prefix is data in the request, not a new model call.

Each step has its own draw id, so two steps of one beam never share a
cached answer. Each step gets `draw_effects`, as a draw does. Each step
also gets the flow labels of its beam, so a flow rule sees the labels of
each earlier round.

The scorer of the input is the step scorer. `agent_sample_score` scores
each step. The score input holds the whole transcript of the beam, and
its `stop` is `step_ended` until the beam is complete. `ExactMatch` and
`JsonSchema` give a `step_ended` step the score 0, so a beam keeps it
below each passed answer. A step that ends with another stop gets a
reject and no score call.

A step continues its beam, so it also continues the step count. A beam of
round `r` holds `r` tool rounds, so its step may run `max_steps - r` more.
With none left, a step that asks for a tool ends `steps_exhausted`. So a
path never runs more tool rounds than one run of the profile. In the same
way, the mandate of a step allows only the delegations that its beam has
not used.

After each round, `beam_rank` keeps the best steps: at most `width` less
the complete beams. It calls `select` once per kept step, so a tie goes
to the lowest draw id, and a reject is never kept. A kept step with a
final answer is complete and leaves the pool. Each other kept step is
live in the next round, in rank order.

The run stops with `completed` when `width` beams are complete, or when
no beam is live. It stops with `rounds_exhausted` after `max_rounds` with
a live beam.
The outcome is `select` over the complete beams, and `selected` holds the
report of the best one. Its transcript is the whole path, but its usage
covers its last step only. The totals are on `SampleReport`. With no
complete beam, the outcome is `no_accepted_draw`.

Each draw record holds `beam`: its `round`, its `parent` step and its
`fate` (`live`, `complete` or `pruned`). So the report holds the verdicts
of each round.

The policy admits `width × expansion × max_rounds` as the draw count,
before the first model call. The product saturates, so an overflow is
refused as `too_many_draws`. The budget and the stops of best-of-N apply
to each round.

Known limits:

- Each step sends its whole beam as input tokens. The loop checks a token
  cap between model calls, and a step makes one call. So a step can pass
  its share of the budget by the size of its beam.
- A step that delegates also runs the model calls of its child. The draw
  count bounds the turns of the steps only.
- The loop guard of a step sees only its own turn. `max_rounds` bounds a
  loop across rounds.
- A step has no context reset, because a reset rewrites the beam.

The design is in [`DESIGN-2446.md`](design/DESIGN-2446.md).

## 21. Answer check (issue #2442)

An `AnswerCheck` scores each final answer of a run in the same run. A bad
answer does not need a second run, so the run does not pay for its
transcript again.

```rust
use autumn_harvest_agent::{AgentTask, AnswerCheck};
use autumn_harvest_agent::sampling::ScorerRef;

let scorer = ScorerRef::deterministic("json_schema").expect("a valid id");
let task = AgentTask::new("Give the order as JSON.")
    .answer_check(AnswerCheck::new("support", scorer).retries(2));
```

The check names three things:

- `kind`: an agent kind with a registered `AgentProfile`. Its
  `SamplingPolicy` (section 19) caps the check.
- `scorer`: a `ScorerRef` (section 17). A judge names its model.
- `retries`: the rejected answers after which the model may answer again.
  0 by default.

### Admission

Before the first model call, the recorded activity `agent_answer_check`
admits the check. The checks go in this order:

1. The kind is a valid name (`invalid_kind`).
2. The kind has a profile (`unknown_kind`).
3. A profile with a tenant belongs to the tenant of the run
   (`other_tenant`). On Postgres, the run tenant that the engine keeps
   applies, not `AgentTask::tenant`. So a run with no tenant cannot use a
   profile with a tenant. SQLite keeps the run tenant too, so the same
   rule holds there.
4. `retries` is at most `max_answer_retries` (`too_many_answer_retries`).
5. The policy allows the scorer and its judge model
   (`scorer_not_allowed`, `judge_model_not_allowed`).
6. The harness has the scorer (`unknown_scorer`).

A refused check fails the run with `sampling refused (<code>)`. No model
call runs. With `report_failure`, the run ends as `failed`. Replay reads
the recorded admission, so a policy change during a run does not reach it.

A task can name each kind of its own tenant. The kind sets the cap, the
scorers and the judge models, not the profile of the run.

### The loop

1. The loop scores each answer that ends a segment as `completed`, in the
   recorded activity `agent_score`. It does not score an answer that ends
   as `tokens_exhausted` or `output_capped`.
2. The score input holds `AgentTask::input`, the answer and the tool
   results of the run. In a follow-up segment, the input is still the task
   input.
3. A score ends the segment as `completed`.
4. A reject adds its reason to `AgentReport.answer_rejections`. While the
   rejections are at most `retries`, the loop adds a user message with the
   reason. Then it asks the model again in the same run.
5. After `retries + 1` rejected answers, the run ends as `answer_rejected`.

The cap counts each rejection of the run, follow-ups included. A context
reset keeps the retry messages of the segment, but not the rejected
answers. A delegated child has no check. Each
draw of `run_draws` with a check admits and checks its own answers.

### Bounds and cost

A retry is one more model call of the same run. A retry is not a tool
round, so `max_steps` does not count it. `max_total_tokens` and the LLM
budgets count it. A retry past a bound ends the run under that bound.

A judge call goes to the cost ledger and the LLM budget (section 17).
`max_total_tokens` and `AgentReport.usage` do not count judge tokens. A
judge call that the LLM budget refuses ends the run as `budget_exceeded`.

A judge call may name only the judge model of the `ScorerRef`, which the
policy admitted, as in section 20. So the scorer must name that model, and
`None` fails. With no judge model, each judge call fails. A failed call
returns `ErrorKind::Config`, and the model is not called.

### What the report and the delivery hold

- Under `answer_rejected`, `AgentReport.text` holds the last rejected
  answer. The delivery sends only the notice "The agent stopped early:
  answer_rejected.".
- A bound that ends the run after a retry does not report the rejected
  answer as the text.
- The transcript keeps each rejected answer and each retry message.
- With `stream`, the durable text of a final answer goes out only after
  the answer passes the check. A reader that reconnects never reads a
  rejected answer. The live token stream still shows each answer while it
  streams.

### Safety and size

The retry message puts the reason between `<reason>` tags. The loop
replaces each `<` and `>` of the reason, so the reason cannot close the
tag. A reason from a judge can still quote the answer. Keep a reason short
and plain.

A score request over the request cap drops its tool results. A request
that is still too large ends the run as `transcript_full`.

### Compatibility

`AgentTask` does not write `answer_check` when it is `None`. A task from
before the field decodes with no check. Its run records no new event, so
it replays unchanged. A worker from before this release ignores the field
and runs with no check. Upgrade every worker before a task sets it. A
decoder from before this release cannot read the stop `answer_rejected`.

`formal/verus/src/agent_sampling.rs` proves the integer kernels and a spec
model of the loop. With every answer rejected, a run with `retries = c`
asks for exactly `c + 1` answers. The proptest
`the_answers_of_a_run_never_pass_the_cap` links the model to the engine
kernels. The design is in [`DESIGN-2442.md`](design/DESIGN-2442.md).

## 22. Refine a kind (issue #2380)

The workflow `agent_refine` runs Propose, Probe and Compose over recorded
runs of one kind. It needs the `eval` feature. It never runs on a live op.
The design is in [`DESIGN-2380.md`](design/DESIGN-2380.md).

```rust
use std::path::Path;
use std::sync::Arc;
use autumn_harvest_agent::refine::{OverlayComposer, RefineInput, RefineMode};
use autumn_harvest_agent::{
    AgentHarness, AgentModel, AgentProfile, MeshBudget, OverlayProposer, ProfileOverlayStore,
    sqlite,
};
use autumn_harvest_sqlite::{ExecutionId, SqliteRuntime};

fn refine(
    model: Arc<dyn AgentModel>,
    profile: AgentProfile,
    store: Arc<dyn ProfileOverlayStore>,
    proposer: Arc<dyn OverlayProposer>,
    composer: Arc<dyn OverlayComposer>,
    db: &Path,
    run: ExecutionId,
    seed: u64,
) -> Result<ExecutionId, Box<dyn std::error::Error>> {
    let harness = AgentHarness::new(model)
        .agent(profile)
        .overlay_store(store)
        .proposer(proposer)
        .composer(composer)
        .refine_sources(Arc::new(sqlite::Sources::open(db)));
    let mut rt = SqliteRuntime::open(db)?;
    sqlite::register(&mut rt, Arc::new(harness));
    let input = RefineInput::new("support", vec![run], 2, RefineMode::Parallel, seed)
        .budget(MeshBudget::daily("refine").max_tokens(200_000));
    Ok(sqlite::start_refine(&mut rt, &input)?)
}
```

On Postgres, install `postgres::Sources::new(pg)` and start the workflow
`agent_refine` with the same input.

| Input | Meaning | Range |
|---|---|---|
| `kind` | The kind to refine. | An agent name |
| `source_runs` | Ended `agent_loop` runs of the kind. | 1 to 16, each once |
| `k` | The width of each round. | 1 to 8 |
| `mode` | `parallel` or `sequential`. | |
| `seed` | The seed of the opaque ids and of each stage. | Any `u64` |
| `budget` | A `MeshBudget` cap on the spend of the run. The run compares its own spend with the caps. The period does not apply. | Optional |
| `holdout` | Items and a scorer that check the chosen overlay. See [Check on held-out items](#check-on-held-out-items-issue-3099). | Optional |

- **Start.** `agent_refine_start` checks each source before any model
  call. A bad source fails the run with a named error:
  `RefineSourceNotFound`, `RefineSourceNotAgentRun`,
  `RefineSourceInFlight`, `RefineSourceOtherKind`,
  `RefineSourceNotReplayable` or `RefineSourceOverCeilings`. The last one
  means that the source ran with a bound above the policy ceilings. Each
  stage of a source checks its replies against the profile of that
  source, as its probe does. A reply must also apply to each other source,
  so the run can carry it to a later source. It must apply to the
  registered profile of the kind too, so the kind can take the chosen
  overlay. Call `AgentTask::kind` when you start an
  `agent_loop` run, so the run names its kind. A run with no kind gets
  `RefineSourceOtherKind`, and so does each run recorded before this
  release. A durable `agent` run has no replay probe yet, so it gets
  `RefineSourceNotReplayable` before the end and kind checks, of any kind
  and in any state. Use a sweep to get sources for such a kind. See
  [Sources of a durable agent kind](#sources-of-a-durable-agent-kind).
- **Parallel.** For each source, k INV and k DOM stages start from one
  base. Each candidate gets one probe. k compositions read the shared
  probes. Each candidate composition gets one probe. One selection
  follows.
- **Sequential.** For each source, k steps. Each step runs INV, DOM, their
  probes, one composition and its probe. A candidate composition is the
  base of the next step. A composition that failed its live re-probe is
  not. The next step keeps the base of the step before.
- **Probe.** `eval::evaluate` against the recorded source, so the base
  rollout costs nothing. A probe that stubs a tool call asks for a live
  re-probe with `probe_effects`. The fork applies the overlay under the
  policy ceilings, as the stages do. The fork id comes from the
  idempotency key of the probe activity. A retry after a crash waits for
  the fork of the first attempt, and forks nothing. The SQLite agent host
  does not run a live re-probe yet, so the probe records
  `live re-probe skipped: SQLite has no fork` in the stage notes.
- **Compose and select.** An `OverlayComposer` reads the probes under
  opaque ids, with the anonymised pool. The pool redacts
  each route that a probe asked for, with its model id. So a route that a
  probe inherits from its source task, or the route of a recorded peer, is
  redacted too. With a workspace store, the composer also reads an
  evidence bundle, which hides the same names. An `OverlaySelector` picks
  one id. The rule picks in its place when no selector is installed, or when
  the selector fails, times out, or names an id outside the pool or a live
  failure. The rule never picks a live failure. Then it takes a completed
  end first, then the fewest stubbed tool calls, then the lowest id.
- **A live failure.** The pool shows the live re-probe of each candidate
  as `AnonymisedEvaluation::live`, an `eval::LiveCheck`. It holds no fork
  id, no cost and no host error, and the pool redacts each run error. A
  live failure is a fork that did not complete: it failed, ended in
  another state, or did not end in time. A failed fork call or wait is not
  one. When each candidate failed live, the select step asks no selector
  and picks none. A run that started before this release keeps the old
  rule. The design is in `docs/design/DESIGN-2579.md`.
- **Budget identity.** For each source, both modes run 3k sessions. Each
  candidate stage adds one probe. A `KeptBase` or `FellBack` stage adds
  none. A run that ran its whole plan checks the counts. A mismatch fails
  it with `RefineBudgetIdentity`.
- **Spend.** A proposer, composer or selector reports each model call
  with `charge`. `ModelProposer` charges each of its calls. Each step
  writes its calls to the cost ledger under the refine run. A probe writes
  one row for each candidate turn that called a model, with the model id
  of that turn. With a budget,
  the run stops before the next step once its own spend reaches a cap. It
  ends as `budget_exhausted` with no `chosen` overlay. A live re-probe
  records its rows under the fork. The run counts the spend of a
  completed fork from its report.
- **Rollout.** An older worker cannot decode a stage request with a
  `sample` above 1. Start a refine run only after every worker runs this
  release.
- **Crash.** Each step is one recorded activity. A crash re-runs only the
  step in flight.

The run ends with a `RefineReport`: the status, the chosen overlay, one
record per stage, each selection, the `RefineLedger` and the gate record.
It holds no id of the refine run and no time, so one seed and one script
give byte-identical reports. A run that chose an overlay goes on to the
adoption gate of section 23. `RefineInput::dry_run` ends the run after the
loop with the status `chosen`. A dry run stores no version and opens no
gate. A dry run with a held-out set stores the chosen overlay as an
inactive version, because the check pins one.

### Check on held-out items (issue #3099)

The loop picks an overlay from probes of the source runs. A gain there can
vanish on other inputs. A held-out set measures the chosen overlay on items
that the loop never reads.

```rust
use autumn_harvest_agent::ExactMatch;
use autumn_harvest_agent::refine::RefineInput;
use autumn_harvest_agent::sampling::{ScorerRef, SweepItem, SweepItems};

fn with_holdout(input: RefineInput) -> RefineInput {
    let items = vec![
        SweepItem::new("What is 2 + 2?").expected("4"),
        SweepItem::new("What is 3 + 3?").expected("6"),
    ];
    let scorer = ScorerRef::deterministic(ExactMatch::ID).expect("a valid id");
    input.holdout(SweepItems::inline(items), scorer)
}
```

When the loop chose an overlay, the run scores two versions with child
sweeps (section 27). The base is the version that was active at refine
start, or the bare profile. The candidate is the chosen overlay, stored as
the inactive version `refine:<run>`.

| `holdout.verdict` | When | Result |
|---|---|---|
| `improved` | The candidate has a higher mean score. | The run goes on to the gate. |
| `shorter` | The scores are equal, and the candidate has a shorter prompt. | The run goes on to the gate. |
| `not_improved` | Any other two scores. | `held_back` |
| `incomplete` | A sweep has no fair score, for example after a provider outage. Or the sampling policy changed between the sweeps. `reason` says why. | `held_back` |
| `budget_exhausted` | The run spent its budget first. | `budget_exhausted` |

- **Report.** `RefineReport::holdout` holds both scores, both token and
  cost sums, the stored version and both prompt sizes. It holds no item and
  no answer. A run that ends as `held_back` keeps its overlay in `chosen`,
  opens no gate and moves no pointer. An operator can still activate the
  stored version.
- **Prompt size.** The size is the bytes of the system text, the tool
  guidance and the skills. It breaks a tie only. A shorter prompt never
  makes up for a lower score.
- **Items.** No proposer, composer or selector request holds an item. Do
  not put the input of a source run in the set. Each item runs one draw.
  Name an item more than once to average the noise of the model.
- **Scorer.** The sampling policy of the kind must allow the scorer
  (section 19). The start step checks the policy, the scorer and a stored
  list before any model call. A refusal fails the run as
  `RefineHoldoutRefused`.
- **Safety.** A held-out draw runs only the tool effects in
  `probe_effects`, as a live re-probe does.
- **Budget.** The sweeps spend the budget of the run. Give it room for two
  draws of each item. With a token cap, each sweep runs one item at a time.
  A cost cap is checked between the steps only. When a sweep child fails in
  the engine, only the cost ledger keeps its spend.
- **Rollout.** An older worker refuses an input with `holdout`. Start such
  a run only after every worker runs this release.

`formal/verus/src/refine_holdout.rs` proves that a kept overlay never
lowers the score. The design is in
[`DESIGN-3099.md`](design/DESIGN-3099.md).

### Sources of a durable agent kind

A durable agent runs many ops in one history, and a probe replays one
task. So its run is no source. Run a sweep over tasks of the kind, and
pass the draws of the sweep as `source_runs`. Each draw is an `agent_loop`
run that names the kind. It is a grandchild of the sweep: the sweep starts
one `agent_sample` run for each item, and that run starts the draws.

A draw runs the profile of the kind. It has no memory, no workspace and no
transcript of a durable agent. So a refine from draws tunes the prompt for
single tasks. The draws of a sweep that ran on an older release name no
kind, and get `RefineSourceOtherKind`.

## 23. The adoption gate

A refine run that chose an overlay does not put it live by itself. The
design is in [`DESIGN-2381.md`](design/DESIGN-2381.md). The gate needs an
overlay store on the harness. With none, the adoption step fails the run
as `OverlayStoreMissing`. A dry run needs no store.

1. `agent_refine_adopt` calls `refine::adopt_over` with the version that
   was active at refine start. A moved pointer ends the run as
   `superseded`. A candidate whose changed parts the policy lists goes
   live as `auto:<run>`, under the daily cap.
   The step puts any other candidate as an inactive version
   `refine:<run>`. After a held-out check, it uses the version that the
   check stored. It also reads the head of the activation log.
2. The run drops each decision that arrived before this point. Then it
   sets `refine_status = waiting_approval`.
3. The run waits on the signal `refine_approval:<run>` until
   `approval_timeout` of its policy passes. The default is 7 days.

| Decision | Payload | Effect | `refine_status` |
|---|---|---|---|
| Approve | `{"verdict": "approve"}` | Activates the version over the version that was active at refine start. | `adopted` |
| Edit | `{"verdict": "edit", "overlay": {...}}` | Checks the overlay under the run ceilings, puts it as `refine:<run>` and activates it. | `adopted` |
| Reject | `{"verdict": "reject", "reason": "..."}` | Activates nothing. The version stays stored. | `rejected` |
| No decision | | As reject, at the deadline. | `timed_out` |

- **Superseded.** Any move of the pointer after refine start wins over a
  decision, by an operator or by another run. So does any move after the
  wait opens. An approve or an edit then activates nothing, and the run
  ends as `superseded`. A retry of a decision never moves the pointer
  again, so it never undoes a rollback.
- **Refused.** The run ceilings or the store can refuse an edit. A lowered
  ceiling can refuse an approve. The run notes the reason and waits until
  the same deadline. A payload that does not decode does the same. A key
  that the verdict does not read fails the decode, so an approve that
  carries an overlay activates nothing.
- **Early decision.** The run drops a decision that arrives before the
  wait opens, as eval does. List the run first. The report counts each
  dropped decision.
- **Attributes.** The run sets `refine_kind` and `refine_status` at each
  end: `adopted`, `rejected`, `timed_out`, `superseded`, `auto_adopted`,
  `unchanged`, `held_back`, `budget_exhausted` or `chosen`. A run that fails in the gate
  gets `failed`.
- **Actor.** The move records the actor `refine:<run>`. History holds the
  signal of the person.
- **Upgrade.** A run that started on an older release opens no gate. It
  ends with `chosen`, as that release did.

```sh
harvest agents profile pending support
harvest agents profile approve <run>
harvest agents profile reject <run> --reason "too long"
harvest agents profile edit <run> --file overlay.json
```

`pending` sends the `filter` of `GET /workflows`, which only a Postgres
server serves. The other commands take the execution id in any UUID
spelling and send its canonical form. On SQLite, `sqlite::decide_refine`
sends a decision, and `ExecutionFilter::search_attribute` lists the runs
that wait. On Postgres, `postgres::decide_refine` sends it.

## 24. The lesson library

Each adoption adds one lesson to the library of its kind. The next refine
of the kind reads the library. The design is in
[`DESIGN-2382.md`](design/DESIGN-2382.md). The library needs a memory store
on the harness that implements `MemoryStore::ensure_block` and
`MemoryStore::apply_labelled`. `InMemoryMemoryStore` does.

- **Scope.** The memory scope `kind:<kind>:lessons` holds one block,
  `lessons`. Each entry is one lesson as one line of JSON. It holds the
  adopted `version`, the `why` and `lesson` text of the select step, the
  `sources` exec ids and the `agents` ids. `agents` holds each agent of
  the kind that a source names: its workflow id, the agent of its memory
  scope `agent:<id>`, and each agent of its mandate chain. It also holds
  each agent of the lessons that the run read. `refine::read_lessons`
  decodes a block.
- **Write.** A run that ends `adopted` or `auto_adopted` runs
  `agent_refine_lesson`. A rejected, timed-out or superseded run writes
  none. The report holds the result in `lesson`: `written`, with the
  version and the evicted count of the attempt that answered, or
  `failed`, with the error. A failed write never undoes the adoption. A
  cancel during the write still cancels the run.
- **Taint.** The lesson keeps the flow labels of the run: each label of
  each source and of the lessons that the run read. The report holds them
  in `flow_labels`. A store that cannot keep labels refuses a labelled
  write.
- **Bound.** The write reads the current `lessons.max_entries`. It removes
  the oldest lessons until the block holds at most that many. A change of
  the bound applies to the next write.
- **Read.** The start step records the library, cut to the newest lessons
  that fit 32 768 rendered characters. A failed read gives no library and
  a warning. Each proposer stage gets it in `ProposeContext::lessons`,
  with its labels. `ModelProposer` puts it in its prompt as data.
- **Why and lesson.** A selector gives the text with
  `OverlaySelector::choose`. The default calls `select` and gives none. A
  rule pick and a sequential run give none.
- **Erase.** `Control::ResetMemory` removes each lesson of the kind whose
  `agents` holds the agent id, also one that other agents share.
  `agent_lesson_match` records the matches first, so a retried removal
  keeps the count. The removal step fails while a match remains.
  `AgentState::lessons_removed` counts them, and `harvest agents erase`
  reports `lessons_removed`. History keeps copies of the text in each
  refine run that read or wrote a lesson. Erase those runs too.
- **Upgrade.** Upgrade each activity worker first: an older worker
  refuses a `ProposeRequest` with `lessons`. A run that started on an
  older release has no source labels, so it writes no lesson. Its report
  notes why.
- **Fleet.** `InMemoryMemoryStore` lives in one process. Each worker of a
  fleet needs the same durable store.

## 25. Refine an agent

The refine loop improves the setup of an agent kind from its recorded
runs. Sections 16, 18 and 22 to 24 describe the parts. This section shows
how the parts fit. [ADR 0016](adr/0016-agent-refinement.md) records the
four decisions, and [ADR 0014](adr/0014-operator-refine-policy.md)
records the policy rule.

```sh
cargo run -p autumn-harvest-agent --features sqlite,eval --example agent_refine
```

`crates/autumn-harvest-agent/examples/agent_refine.rs` runs the loop on SQLite
with scripted models. It needs no API key and no network. The refine
workflow needs the `eval` feature.

1. Op 1 is a recorded `agent_loop` run of the kind `support`. Its prompt
   lacks a refund rule, so the `ExactMatch` scorer rejects its answer.
2. `agent_refine` with k = 1 reads op 1. The proposer adds the rule, and
   the probe replays op 1 under the candidate.
3. The run waits at the adoption gate. The example approves it.
4. Op 2 goes to the durable agent `support/customer-2`. It reads the
   adopted version 1, so its answer passes. The example exits non-zero
   when op 2 fails.

Its tests also send a reject. Op 2 then fails, so the check is not
vacuous.

### The loop

The loop runs offline. It reads ended runs only, and it never changes an
op in flight. A durable op reads the active version at its start. It
never reads a waiting candidate.

1. **Policy.** The run reads the `RefinePolicy` of the kind once, through
   a recorded activity ([section 18](#18-the-refine-policy-issue-2394)).
2. **Propose.** A proposer writes INV and DOM candidates from the
   evidence of the source runs
   ([section 16](#16-propose-an-overlay-issue-2379)). It tries up to
   `proposal_attempts` times. With no valid reply, the stage inherits its
   base.
3. **Probe and compose.** Each candidate replays against its source. A
   composer combines the probed candidates
   ([section 22](#22-refine-a-kind-issue-2380)). In parallel mode, a
   selector or the fallback rule picks one. In sequential mode, each
   composition is the base of the next step. Neither mode takes a
   composition that failed its live re-probe.
   With a held-out set, the run then scores the chosen overlay and its base
   on other items. It holds back an overlay with no gain
   ([held-out items](#check-on-held-out-items-issue-3099)).
4. **Adopt.** The chosen overlay goes to the adoption gate
   ([section 23](#23-the-adoption-gate)).
5. **Learn.** With a memory store, each adoption adds one lesson to the
   lesson library of the kind ([section 24](#24-the-lesson-library)).

Run the loop from a schedule or by hand. Never run it on the path of an
op.

### The budget identity

A session is one proposer or composer stage. For each source, both modes
run 3k sessions. Each candidate stage adds one probe. A `KeptBase` or
`FellBack` stage adds none. A run that ran its whole plan checks the
counts, and a mismatch fails it with `RefineBudgetIdentity`. In the
example, k = 1 gives 3 sessions. The INV stage keeps its base, so the run
makes 2 probes. With a `MeshBudget`, the run stops before the next step
once its spend reaches a token or cost cap.

### Ceilings

The operator sets the ceilings. Each stage, each probe, the store and the
gate apply an overlay under them.

- `ceilings.max_steps`, `ceilings.max_total_tokens` and
  `ceilings.max_output_tokens` bound the three `max_*` fields.
  `ceilings.models` lists the models that an overlay may name. The
  default of each is `null`, the profile value, so an overlay can only
  narrow.
- An overlay can set `read_only`, but it cannot clear it. No policy
  setting allows a clear.
- An overlay holds a prompt, guardrails, tool guidance, skills, a model,
  bounds and `read_only` only. It has no field for tools, tool rules,
  flow rules, a mandate, scripts or plugins. It refuses an unknown key
  when it decodes, so a model cannot add one.

### Probes and their safety

A probe replays the recorded source, so the base rollout costs nothing.
No tool runs in a replay. The recorded outcome of the same call answers
a tool call, and a call with no recorded outcome gets an error stub
([section 12](#12-evaluate-a-candidate-overlay)). A probe with a stub
asks for a live re-probe on a fork. The tool-call activity of that fork
runs only the `ToolEffect`s of `probe_effects`. By default,
`probe_effects` holds `read_only` only. So a live re-probe runs no tool
that declares a write. The SQLite agent host does not run a live re-probe
yet, so a SQLite run skips it and notes it.

### Adoption

By default, a person adopts each overlay. `auto_adopt.parts` is empty,
so the chosen overlay waits at the gate. A person approves, edits or
rejects it before `approval_timeout`. No decision at the deadline counts
as a reject. An operator can list parts in `auto_adopt.parts`. A
candidate that changes only those parts then goes live without a person,
under the daily cap `auto_adopt.max_per_day`.

### The policy

Each setting of `RefinePolicy` is a runtime operator setting with a safe
default. [The settings table](#18-the-refine-policy-issue-2394) lists
each one with its default and range. This section names the settings
that shape the loop. Only an operator writes the policy. No model output
carries it, so the loop cannot widen its own gate.

### The lesson library

With a memory store, each adoption adds one lesson to the library of the
kind. The next run reads the library and gives it to each proposer as
data, with its flow labels. `lessons.max_entries` bounds the library,
and the oldest lesson goes first. The example installs an
`InMemoryMemoryStore`, so its run writes one lesson.

## 26. The vote strategy

A vote runs a task many times, keys each final answer, and selects the
most common key. This is self-consistency. It needs no scorer and no
judge, so its only spend is the draws. It works when an answer has a
canonical form, such as a number, a label or a tool name.

```rust
use autumn_harvest_agent::sampling::{AnswerKey, SampleInput};

// The policy of `researcher` must list `vote`, with `max_draws >= 5`.

let input = SampleInput::vote("researcher", "What is 17 * 23?", 5, AnswerKey::LastNumber)
    .concurrency(1);
// SQLite: autumn_harvest_agent::sqlite::start_sample(&mut rt, &input)
```

| Key | The key of an answer |
|---|---|
| `trimmed` | The answer with no white space at each end. |
| `last_number` | The last decimal number, in canonical form: `1,200.50` gives `1200.5`, and `.5` gives `0.5`. Only ASCII digits count. An exponent is a number of its own, so `1e5` gives `5`. |
| `{"json_field": "/a/b"}` | The field at a JSON pointer (RFC 6901) of the JSON answer. A string gives its trimmed text. A number gives its exact decimal form, so `1`, `1.0` and `1e0` all give `1`, and no digit is lost. `null` gives no key. Each other value gives its JSON text. |
| `{"custom": "id"}` | The result of the app `AnswerKeyFn` with this id, which must be an agent name. Add it with `AgentHarness::answer_key`. Make it a fast, pure function: it runs inline, with no time budget. |

- **Votes.** Only a draw that completed casts a vote. A draw with no key,
  or with a key over 1 KiB as JSON text, casts no vote. Its verdict is a
  reject that names the reason. A draw with a key gets a score of 1.
- **Winner.** The key with the most votes wins. A tie goes to the key
  whose first vote has the lowest draw id. The run selects that first
  draw. With no vote at all, the outcome is `no_accepted_draw`.
- **Early stop.** After each wave, let `lead` and `second` be the top two
  counts, and `left` the draws not yet started. When draws are left and
  `lead > second + left`, the run starts no more draws, and `stopped` is
  `settled`. Each draw of the wave counts. When the last wave decides the
  vote, `stopped` is `completed`. Verus proves that the winner and its
  first draw are then those of the full run, for each way the left draws
  could vote. It also proves that the order in which draws end does not
  change the winner.
- **Concurrency.** A vote takes the cap of the policy by default. A run
  whose draws fit in one wave never stops early. A lower concurrency lets
  the run stop after fewer draws.
- **Failures.** A failed key activity gives the draw a reject, and the
  run stops with `score_failed`. So does a worker that has no function
  for an app key, so a fleet that is half upgraded never casts empty
  votes. A failed key wins over a settled vote and over a budget stop. A
  settled vote wins over a budget stop.
- **Report.** `SampleReport::tally` holds the votes of each key, the
  winner first. `SampleDraw::key` holds the key of each draw.
- **Durability.** The recorded `agent_vote_key` activity applies each
  key, built-in or app. So replay reads each key, and a later change to a
  key rule never changes a recorded run. After a crash, replay rebuilds
  the tally, and the run starts only the draws that are missing.
- **Refusals.** Each one comes before any model call: a kind whose policy
  does not list `vote` (`strategy_not_allowed`), a vote with a scorer
  (`scorer_not_used`), a key that is not valid (`invalid_answer_key`) and
  an app key that the harness lacks (`unknown_answer_key`). Best-of-N and
  rejection with no scorer give `no_scorer`.
- **The gate of an app key.** The policy does not list app keys. A vote
  can name only a function that the app added to its harness, and the
  function gets no model and no context.

The draws share the token budget and the draw effects of section 20. The
design is in [`DESIGN-2444.md`](design/DESIGN-2444.md).

## 27. Dataset sweep (issue #2448)

`agent_sweep` runs one strategy over a fixed set of inputs, durably. Each
item runs as a child `agent_sample` run (section 20). The report holds one
row for each item and the totals. So a sweep compares strategies, such as
best-of-3 with a cheap model against one draw with a strong model.

```rust
use autumn_harvest_agent::ExactMatch;
use autumn_harvest_agent::sampling::{
    SampleStrategy, ScorerRef, SweepInput, SweepItem, SweepItems,
};

let items = vec![
    SweepItem::new("What is 2 + 2?").expected("4"),
    SweepItem::new("What is 3 + 3?").expected("6"),
];
let input = SweepInput::new(
    "researcher",
    SweepItems::inline(items),
    SampleStrategy::single(),
    ScorerRef::deterministic(ExactMatch::ID).unwrap(),
)
.concurrency(1)
.max_total_tokens(50_000);
// SQLite: autumn_harvest_agent::sqlite::start_sweep(&mut rt, &input)
```

Install `ExactMatch::per_item()` as the scorer, so each item compares
with its own expected answer. `examples/sweep_compare.rs` compares two
strategies and prints the table.

### Admission

Before the first model call, the sweep checks these, in order:

1. The kind is a valid name (`invalid_kind`).
2. The list has at least one item (`no_items`), at most `MAX_SWEEP_ITEMS`
   (`too_many_items`), and no inline item over `MAX_SWEEP_ITEM_BYTES`
   (`item_too_large`).
3. The kind has a profile (`unknown_kind`). A pinned overlay version needs
   an overlay store (`no_overlay_store`) that holds it.
4. The policy cap covers the item concurrency
   (`too_many_concurrent_draws`).
5. The policy admits the strategy, the draws and the scorer of one item,
   as `agent_sample` does. A sweep needs a scorer, so it refuses a vote
   (section 26) with `scorer_not_used`.
6. A stored list matches its reference. The first page read checks it.

The items and their draws share the `max_concurrent_draws` cap of the
policy. `sweep_plan` gives the item concurrency `c`: the ask, or else the
cap or the item count, whichever is lower. A best-of-N item gets
`d = cap / c` draws at the same time, at most `n`. A beam item gets
`d = cap / c`, at most `width × expansion`. Each other strategy gets
`d = 1`. So `c × d` is never above the cap. The report holds `c` in
`concurrency` and `d` in `draw_concurrency`.

### Crash and resume

Each item is one child run, so history records the end of each item. A
crash runs only the items in flight again. A completed item never runs
again, and its model calls are not sent again.

### The budget

The items share one token budget: `max_total_tokens` of the input. The
sweep starts each wave of items with the tokens that are left. Item `i` of
a wave gets the cap `sibling_cap(left, width, i)`. A failed child returns
no spend, so its whole share counts as spent.

An item that spends its token share, or the token cap of its profile,
stops as `budget_exceeded`. The sweep goes on with the tokens that are
left, and stops when none is left.

The LLM budgets apply to each child, as to each run. When an LLM budget
refuses a call of a child, the sweep stops after that wave. A child whose
every draw an LLM budget refused before any spend is `not_run`. Each item
that did not start is `not_run` too. `stopped` is then `budget_exceeded`.

### Configuration changes

Each child reads the profile and the policy of the kind again, as every
`agent_sample` run does. A run never carries a policy, so a sweep cannot
pin a policy. It can pin an overlay version (see below). Each row holds the policy `revision` and the `overlay_version`
that its child read. When a child reads another revision or another
overlay version than the sweep, the sweep stops after that wave with
`config_changed`. So an operator change applies at once, and one report
never mixes two configurations without saying so.

### Pin an overlay version (issue #3099)

A sweep applies the active overlay of its kind. To measure a candidate
before it goes live, name its stored version:

```rust
use autumn_harvest_agent::OverlayVersion;
use autumn_harvest_agent::sampling::SweepInput;

fn compare(sweep: &SweepInput, version: OverlayVersion) -> [SweepInput; 2] {
    [sweep.clone().bare_profile(), sweep.clone().overlay(version)]
}
```

- `overlay(version)` applies that version, active or not. `bare_profile()`
  applies none. With neither, each child reads the active version.
- The report and each row hold the pinned version in `overlay_version`.
- The pin names a version and never overlay text. A version is immutable,
  so each run traces to one overlay.
- The ceilings of the refine policy still apply. A version above them fails
  the sweep.
- An activation during the sweep does not change or stop a pinned sweep. A
  sampling policy change still stops it.
- `SampleInput` has the same two methods.
- An older worker refuses an input with a pin. Pin a version only after
  every worker runs this release.

### Items by reference

A workflow input holds at most 2 MiB. Put a larger list in a
`SweepItemStore`, and pass the reference:

```rust,no_run
# async fn demo(
#     payload_store: std::sync::Arc<dyn autumn_harvest::payload_store::PayloadStore>,
#     codecs: autumn_harvest::payload_codec::PayloadCodecs,
#     harness: autumn_harvest_agent::AgentHarness,
#     list: Vec<autumn_harvest_agent::sampling::SweepItem>,
# ) -> Result<(), autumn_harvest_agent::AgentError> {
use autumn_harvest_agent::ExactMatch;
use autumn_harvest_agent::sampling::{SampleStrategy, ScorerRef, SweepInput, SweepItemStore};

let store = SweepItemStore::new(payload_store, codecs);
let items = store.put(&list).await?; // SweepItems::Stored(..)
let harness = harness.sweep_items(store);
let scorer = ScorerRef::deterministic(ExactMatch::ID).expect("a valid id");
let input = SweepInput::new("researcher", items, SampleStrategy::single(), scorer);
# let _ = (harness, input);
# Ok(())
# }
```

- The reference holds the key, the SHA-256 digest of the list, the item
  count and the size. Each read checks all three, so the list cannot
  change during a sweep.
- A list holds at most `MAX_SWEEP_LIST_BYTES` (16 MiB).
- The `agent_sweep_items` activity reads one page at a time. A page holds
  at most `MAX_SWEEP_PAGE_BYTES` (1 MiB) of items, and at least one.
  History records each page. Keep the activity result cap of the engine
  above 2 MiB.
- The codec registry encodes the list, so an encrypting codec encrypts it
  at rest. The digest binds the plain list, so a list from before a codec
  rollout still reads.
- The store read has the hook timeout of the harness.
- Give the store its own payload store. The orphan sweep of an engine
  store deletes a blob that no run references.
- The store is not scoped to a tenant. A reference names one list by its
  key and its digest.

### The report

`SweepReport::rows` holds one `SweepRow` for each item, in item order:

- `status`: `completed`, `budget_exceeded`, `failed` or `not_run`;
- `verdict`: the verdict of the selected draw. With no selection, it is
  the best score, else the first reject. A reason is cut to 256 bytes;
- `accepted`: whether the item selected a draw that passed. A cascade
  that escalates keeps its best answer, but it is not accepted;
- `answer`: the selected answer, cut to 512 bytes;
- `draws`, `usage` and `cost_usd_micros`: the spend of the item tree,
  judge calls included;
- `revision` and `overlay_version`: the configuration of the child;
- `faulted`: whether a draw or its score failed, or an answer was too
  large to score. The verdict then says nothing about the answer;
- `error`: the error of a child that failed in the engine. The sweep goes
  on after a failed child.

`SweepReport::totals` holds `mean_score` (a reject counts as 0),
`accept_rate` (accepted over run), `usage`, `cost_usd_micros` and
`cost_per_accepted_usd_micros`. The total cost equals the cost ledger rows
of the sweep tree, except for a failed child, whose spend only the ledger
keeps. `stopped` is `completed`, `budget_exceeded` or `config_changed`.

Each child runs with `SampleInput::brief`, so its result in the sweep
history holds no transcript. The sweep does not use continue-as-new.
`MAX_SWEEP_ITEMS` (1000) bounds its history. Nothing in the policy caps
the draws of one sweep: set `max_total_tokens` to bound its spend. The
design is in [`DESIGN-2448.md`](design/DESIGN-2448.md).

### The sweep tool (issue #2716)

A running agent can start a sweep with the `sweep` workflow tool. An
operator turns it on for a run or a kind. The ceiling is required:

```rust
use std::num::NonZeroU32;

use autumn_harvest_agent::sampling::ScorerRef;
use autumn_harvest_agent::{AgentProfile, Answered, SweepTool};

let scorer = ScorerRef::deterministic(Answered::ID).expect("a valid id");
let ceiling = NonZeroU32::new(640_000).expect("not zero");
let sweep = SweepTool::new("research", ceiling, scorer)
    .max_items(40)
    .flow_label("outside_text");
let profile = AgentProfile::new("assistant").sweep(sweep);
# let _ = profile;
```

- The model calls `sweep` with an `instruction` and `items`, a list of
  `{label, source}`. Each item text is the instruction, the label and the
  source.
- The workflow runs one `agent_sweep` child with a single draw for each
  item. No activity runs the call, so the tool timeout does not apply. A
  crash resumes the child.
- Each call sets `max_total_tokens` to the ceiling of the setting, or to
  the tokens that the parent has left under its own cap, whichever is
  lower. With no token left, the call gets an error result. The call
  cannot change the kind, the ceiling, the scorer or the concurrency. A
  call with an unknown key, no item, a blank instruction or more items than
  `max_items` gets an error result, and no child starts.
- The result holds `text`, the answers joined as `label: answer`, then one
  row for each item (`label`, `ok`, `status`, `tokens`, `error`,
  `verdict`), `stopped` and `spent`. `spent` names the ceiling, the tokens
  and the cost of the sweep tree.
- `verdict` is what the scorer said: `{"score": 0.5}` or
  `{"reject": "reason"}`. So the model reads in the same op why a row is
  not `ok`. A reason is cut to 256 bytes (`MAX_SWEEP_REASON_BYTES`). A row
  with no draw has no `verdict`. A score carries no text, so a scorer that
  must explain itself rejects with a reason.
- The parent counts the usage and the cost of the sweep tree in its own
  report. A sweep that fails in the engine gives an error result. Its spend
  is in the ledger only.
- Each draw starts with the flow labels of the parent, as a delegated
  child does (`SweepInput::flow_labels`, then `SampleInput::flow_labels`).
  So a flow rule in a draw sees what the parent read.
- Each draw keeps the effects of the parent. A read-only parent gives
  read-only draws, and each draw keeps only the effects that the parent
  and the policy both allow (`read_only` and `allowed_effects` on the
  sweep input and the sample input).
- The labels that the draws of an item exercised come back in
  `SweepRow::flow_labels`, and they join the run.
- The result also adds `flow_labels` of the setting to the run, so a rule
  sees that the run read outside text.
- A draw and a delegated child never get the tool, so a sweep never
  nests. A call in a probe gets an error result.
- `Answered` accepts each completed run with a non-empty answer. It fits
  items with no expected answer.

The design is in [`DESIGN-2716.md`](design/DESIGN-2716.md).

## 28. Inference strategies

A strategy runs more than one draw of one task, scores each draw and
selects one answer. Each draw is a durable child run, so a crash costs one
draw. A strategy pays off when one draw is often wrong and a check can
tell a right answer from a wrong one. The example runs one task under
four strategies, with a scripted model and no API key:

```sh
cargo run -p agent-strategies
```

It prints the selected answer, each draw and the cost of each run. The
cheap model misses on its first draw, so the single draw finds nothing.
Best-of-3 finds the answer with 3 cheap draws. The vote stops after 4 of
5. The cascade pays for the strong model once.

| Strategy | Draws | It pays off when | Policy setting |
|---|---|---|---|
| `single` | 1 | One draw is usually right, or no check exists. | none |
| `best_of_n` | `n` | A scorer can rank answers, and draws differ. | `best_of_n` in `strategies`, `max_draws` ≥ `n` |
| `rejection` | up to `max_attempts` | A check passes or fails, and a pass is common. It stops at the first pass. | `rejection` in `strategies`, `max_draws` ≥ `max_attempts` |
| `vote` | up to `n` | Answers have a short key, such as a number, and no scorer exists. It stops when the leader cannot lose. | `vote` in `strategies`, `max_draws` ≥ `n` |
| `cascade` | up to one per tier | A cheap model is often right, and a check can tell when it is not. It stops at the first tier that passes. | `cascade` in `strategies`, each tier model in `cascade_models`, `max_draws` ≥ the tiers |
| `beam` | `width × expansion × max_rounds` | A task takes many model turns, and a step scorer can rank partial work. | `beam` in `strategies`, `max_draws` ≥ the draws |

- Section 19 holds each [policy setting](#19-sampling-policy-issue-2439).
  By default a kind has no strategy, so each run is one draw.
- A score comes from a `Scorer`: a pure check, a test run or a judge
  model. Section 17 shows [how to score a run](#17-score-a-run-issue-2441).
- A draw that the run does not select runs `ReadOnly` tools only, by
  default. An operator widens `draw_effects` per kind.
- Each draw counts against the LLM budgets and the cost ledger. A durable
  agent and a mesh also count each draw against the mandate
  ([section 15](#15-durable-agents)).
- Section 27 compares strategies over a fixed input set with
  [a dataset sweep](#27-dataset-sweep-issue-2448).

[ADR 0017](adr/0017-inference-strategies.md) records the design choices.
The plan is in [`DESIGN-2450.md`](design/DESIGN-2450.md).

## 29. Reversibility of agent writes (issue #2972)

This section is the reference. Start with the
[reversibility guide](reversibility.md), which has a runnable example.

`ToolEffect` says who can see a change. A second axis, `Reversibility`,
says whether the harness can take the change back. A call has a class
on each axis, and the two axes form a product order with the top cell
`(External, Irreversible)`. [ADR 0023](adr/0023-write-reversibility.md)
records the decision. [The design hub](design/DESIGN-2972.md) holds the
model and the plan of each phase.

Phase 0 ships the types, the built-in declarations, a startup lint and a
pure gate kernel. It changes no runtime behaviour. Phase 1 adds the
`Shadow` mode, which only counts what a gate would do. A run that does not
opt in still records the same bytes as before. Phase 2 adds outcome kinds
and allows the `Enforce` mode (issue #3031). Phase 3 adds undo tokens and
compensation, and lifts the class clamp (issue #3052). Phase 4 imports the
tools of an MCP server at the top class (issue #3067). Phase 5 records
each resolved write in an opt-in [write ledger](#the-write-ledger-phase-5).
[Shadow mode](#shadow-mode-phase-1) below tells an operator how to opt in
safely. [Enforce mode](#enforce-mode-phase-2) says when to turn it on.
[The lift of the class clamp](#the-lift-of-the-class-clamp-phase-3) says
what phase 3 changes for a tool that declares a class below
`Irreversible`. [Imported MCP tools](#imported-mcp-tools-phase-4) says how
an operator pins an imported tool.

**Declare a tool.** `Tool` has new provided methods. A tool that
overrides none of them keeps its behaviour and reads as `Irreversible`.

- `reversibility()` returns `Clean`, `Residue` or `Irreversible`. The
  default is `Irreversible`.
- `idempotent()` says that a repeat under the same idempotency key changes
  nothing more. The default is `false`.
- `retriable()` says that a failed call may run again after a pivot. It
  counts only together with `idempotent()`. The default is `false`.
- `confinement()` and `builtin()` return sealed values. Only a built-in
  tool of this crate can build one, so an app tool returns `None`.
- `reconciles()` and `reconcile(input, capture, ctx)` (phase 2) find out
  whether a call with an unknown outcome landed. The result is a
  `Reconciled`: `Landed`, `NotLanded` or `Unknowable`. `reconciles()`
  defaults to `idempotent()`. The default `reconcile` runs an idempotent
  call again under the same key and returns `Landed` with its output. For
  any other tool it returns `Unknowable`. Return `Reconciled::not_landed()`
  only after a strongly consistent lookup by the key found nothing, and the
  reconcile itself applied a fence. `capture` is `None` until phase 3.

`ToolContext` has two phase 2 fields. `attempt` is the run of the call
under its key, from 1. `approval` names the approval signal that released
the call, if any. `ToolContext::new` sets 1 and `None`. The harness sets
`approval` after an `Approve` or an `Edit`, only in a run that opts in with
a mode other than `Off` (issue #3021). Such a run records the
`agent_reversibility_unknown` patch after its mode. Any other run keeps its
old request bytes, so its tool reads `None`.

`FnTool` has a setter for each plain value. The lint below reads them:

```rust
use autumn_harvest_agent::reversibility::{Finding, lint_tool};
use autumn_harvest_agent::{FnTool, Reversibility, ToolEffect};
use serde_json::json;

let send = FnTool::new("send_email", "Send one email.", json!({"type": "object"}), |_input| async move {
    Ok(json!({"sent": true}))
})
.effect(ToolEffect::External)
.reversibility(Reversibility::Irreversible)
.idempotent();
assert!(lint_tool(&send).is_empty());

let edit = FnTool::new("edit_note", "Edit a note.", json!({"type": "object"}), |_input| async move {
    Ok(json!({"saved": true}))
})
.reversibility(Reversibility::Clean)
.idempotent();
let found: Vec<Finding> = lint_tool(&edit).into_iter().map(|lint| lint.finding).collect();
assert_eq!(found, [Finding::Clamped { declared: Reversibility::Clean }]);
```

**The startup lint.** `AgentHarness::tool` lints each app tool and logs
each finding with `tracing`. Startup never fails.

- `undeclared` (warn): the tool returns each default value, or it declares
  `Unknown`. The lint cannot see whether a tool overrides a method. So an
  `Irreversible` tool that is not idempotent reads as undeclared.
- `clamped` (warn): the tool declares a class below `Irreversible`, its
  basis is not `HarnessVerified`, and it does not compensate. The harness
  holds no undo for the call, so it reads the class as `Irreversible`.
  From phase 3 on, a call of such a tool that runs with no token is a
  violation.
- `unsafe_retriable` (error): the tool declares `retriable()` without
  `idempotent()`. The flag then reads as `false`.

`reversibility::lint_tool` and `reversibility::startup_lint` return the
same findings and log nothing. The lint skips a built-in whose own sealed
marker binds. A wrapper that forwards the marker of another tool is linted
as an app tool.

**Built-in tools.** Each built-in declares its row of the
[built-in declaration table](design/DESIGN-2972-0-types.md#54-built-in-declarations).
A row gives the scope, the class, the basis and the role of the tool.
Trust comes from the sealed marker and a fixed list, never from a name
alone. So an app tool named `swarm_release` records the basis `Declared`.
`reversibility::declared_class` derives the `CallClass` that any tool
declares, before the clamp.
`reversibility::WORKFLOW_TOOLS` gives the class of each tool that the
workflow runs itself.

**Wire fields.** Phase 0 adds optional fields to the task, the profile, the
state, the report, the model turn and the tool call payloads. Each field is
omitted when unset, so an old payload decodes and keeps its bytes. An
unknown value decodes to a catch-all. The
[wire-shape section](design/DESIGN-2972.md#13-wire-shapes) of the hub
names each field. Phase 1 reads and writes them only for a run that opts
in.

**The kernel.** `reversibility::kernel` holds the pure gate and the unit
rules of the pivot rule. Verus proves them in
`formal/verus/src/agent_reversibility.rs`. Phase 1 wires the kernel into
the harness. The [phase 0 record](design/DESIGN-2972-0-types.md) lists
what phase 0 ships and its tests.

### Shadow mode (phase 1)

Under `Shadow` the harness computes the class of each call, the table
cell, the unit and its phase. It counts each Ask and Deny that a gate
would add. It changes no decision: each call runs or waits exactly as it
does with no opt-in. So an operator measures the approval load of an
agent kind before any behaviour changes. The
[gate of the phase 1 record](design/DESIGN-2972-1-shadow.md#10-gate-and-what-it-ships)
lists what phase 1 ships.

`Shadow` still only records under the phase 3 patch (issue #3052). It
schedules no capture and sends no guarded write, so each call mints no
token. It keeps no registry, so it compensates nothing and reads no
`tool_undo`. Its classes keep the clamp, so its counters equal those of
phase 2.

**The ceilings.** `AgentHarness::reversibility_ceiling` accepts `Off`,
`Shadow` and `Enforce`. Phase 1 refused `Enforce`, because outcome kinds
first exist in phase 2. Issue #3031 lifted that refusal when the phase 2
gate closed. The builder always refuses `Unknown` with
`CeilingRefused::Unknown`.

**The opt-in and the ceiling.** Two settings decide the mode of a run:

- The opt-in is what a run asks for. An `agent_loop` run reads
  `AgentTask.reversibility`. A durable agent reads
  `AgentProfile.reversibility` at the start of each op. `None` and
  `Some(RevMode::Off)` are no opt-in.
- The ceiling is what the worker allows. It defaults to `Off`.
- The effective mode is the lower rank of the two. An opt-in of a newer
  mode decodes as `Unknown` and takes the ceiling.
- A fan-out child and a draw take the mode of their parent.
- `reversibility`, `attended` and `waivers` are gate keys. No overlay, op
  or refine decision can set them.

```rust
use std::error::Error;
use std::sync::Arc;

use autumn_harvest_agent::{AgentHarness, AgentModel, AgentTask, RevMode, Waiver};
use serde_json::json;

fn shadow(model: Arc<dyn AgentModel>) -> Result<(AgentHarness, AgentTask), Box<dyn Error>> {
    // One exact cell of one tool, for runs that a person starts.
    let waiver: Waiver = serde_json::from_value(json!({
        "kind": "native",
        "tool": "send_email",
        "scope": "external",
        "class": "irreversible",
        "sources": ["run"],
        "expires_at": "2027-06-30T00:00:00Z",
    }))?;
    let harness = AgentHarness::new(model)
        .reversibility_ceiling(RevMode::Shadow)?
        .waiver(waiver.clone())?;
    let mut task = AgentTask::new("Send the weekly report.").attended();
    task.reversibility = Some(RevMode::Shadow);
    task.waivers = Box::new([waiver]);
    Ok((harness, task))
}
```

**The patch ids.** A run reads its mode once, at its start. A durable
agent reads it at the start of each op. The read waits on the probe
signal `agent.reversibility.probe`, asks the `agent_reversibility` patch
and records the effective mode in the side effect `agent.reversibility.mode`.
Each new enum value of a later release takes its own
`agent_reversibility_value_<name>` patch. Phase 1 adds no value, so the
vocabulary of each run is 1. A run with no opt-in asks nothing, so it
records no marker. A run that was in flight at the deploy stays `Off` to
its end. The [hub patch ids](design/DESIGN-2972.md#22-patch-ids) list
each patch and its phase.

**The drain precondition.** An opted-in run records the
`agent_reversibility` marker, also under a ceiling of `Off`. A worker of
the previous release that replays that history meets an unknown marker,
and the replay diverges. So follow this order:

1. Deploy the phase 1 release to every worker. Keep the ceiling at `Off`
   and set no opt-in.
2. Wait until no worker of the previous release runs.
3. Set the opt-in on a task or a profile, and raise the ceiling to
   `Shadow`.

Raising the ceiling also needs step 2. Until the drain ends, an old worker
can drop a new field. A model turn with no classes then counts in
`unclassified_turns`. A tool call with no class counts in
`unclassified_outcomes`, and a shared call then counts as a pivot. The
[hub drain precondition](design/DESIGN-2972.md#23-drain-precondition-and-old-workers)
lists each field that an old worker drops, and why each drop fails safe.

On SQLite, `sqlite::register` adds the harness to the shared state of the
runtime, so the workflow can read the ceiling. Call
`SqliteRuntime::set_shared_state` before `register`, never after. A later
call replaces the map, and the ceiling then reads `Off`. The tool calls
still run, because their activity holds the harness itself.

**The table.** The model-turn activity records the class of each call in
`ModelTurn.classes`. It then applies the
[policy table](design/DESIGN-2972.md#14-policy-table) as its own
`Strictest` layer, after the app policy and the flow rules. So an app
`by_name` Allow cannot lower a table Ask. Under `Shadow` the app decision
stands. The workflow counts `would_ask` or `would_deny` when the table is
stricter than the app layers. A call that the workflow runs itself, such as
`delegate` or `sweep`, takes the class of
`reversibility::WORKFLOW_TOOLS`.

The tool-call activity computes the class of the call again, from the live
tool. It records that class in `ToolOutcome.class`. A class above the
bound of the turn is a violation. Under `Shadow` the call still runs.

From phase 2 the activity also records `ToolOutcome.kind`: `no_effect`,
`effect`, `unknown` or `awaiting_authorization`. An `unknown` kind carries
`ToolOutcome.unknown` with its cause. A refusal of the harness, a failure
of a confined tool or a trusted read, and `ErrorKind::Refused` from a
compiled-in tool are `no_effect`. Any other tool error is `unknown`, because
the tool may have acted first. A run that does not opt in records a kind
only on a fault path: a timeout, a failed save or a refused re-run.

A run that passed the `agent_reversibility_unknown` patch folds each call
into its unit by that kind (issue #3022). A `no_effect` or
`awaiting_authorization` call changes nothing. An `unknown` call is P for a
shared tool. An outcome with no kind reads as `unknown` when it is an
error, and as `effect` otherwise. A kind that the binary does not know
fails the workflow task, so a newer worker can run it.

The workflow gives a kind to each outcome that it makes itself, in such a
run only (issue #3027):

- A policy Deny, a rejection, an approval timeout, an unreadable decision,
  a probe refusal and an interrupted approval wait are `no_effect`. So are
  a refused authorization and an interrupted connect wait, because the
  tool asks before it acts.
- A tool that the workflow runs is `effect` when it acts, and `no_effect`
  when it refuses. An inline delegation whose child does not complete, and
  a sweep whose child fails, are `unknown`. A durable-peer Ask is `effect`
  once its message is out.
- An interrupt that cancels a started `interruptible` call gives
  `unknown` with the cause `interrupted` (P4). It is never reconcilable,
  because the tool can still be running. When the turn recorded the call
  as confined or as a trusted read, it is `no_effect`. Under `Enforce` the
  call adds a pending entry, so the next call of the tool asks.

No history records an outcome that the workflow made, so these kinds move
only the unit fold and the pending gate.

**`attended` and waivers.** Two modifiers lower a table Ask to Allow. They
never lower a Deny, and the pivot rule ignores them.

- `AgentTask::attended()` marks a run that a person watches. It lowers an
  Ask in the `Clean` and `Residue` rows only. A follow-up segment is not
  attended. In a durable agent, an op for a message from a person is
  attended. A heartbeat tick, a follow-up and a peer message are not.
- A waiver lowers one exact cell of one tool. Its `sources` name the
  segments that it applies to: `run`, `heartbeat`, `followup` or `peer`.
  Its `expires_at` is required, and `null` means never. The model-turn
  activity reads its own clock for the expiry, once per turn, and records
  the index of each waived call in `ModelTurn.waived`.
- Put a waiver in `AgentProfile.waivers`, or add it with
  `AgentHarness::waiver`. A task waiver lowers a cell only when the
  harness holds an equal waiver, because any client can start a run.
  `AgentHarness::waiver` refuses a waiver with no source or of an unknown
  kind.
- A `native` waiver matches a compiled-in tool by its exact name, and
  never an imported MCP tool. An `mcp` waiver names the server, the tool
  on the server and the `entry_digest` of its manifest entry. It matches
  only while that entry applies with that digest. A drift or a new pin
  voids it, so the tool asks again. A waiver of a demoted tool matches
  nothing.

**Units and the pivot rule.** A unit is a span of work that may hold at
most one pivot: compensable steps, then one irreversible step, then
retriable steps only. The
[hub units section](design/DESIGN-2972.md#15-units-and-the-pivot-rule)
gives the roles and the phase machine.

- An `agent_loop` run opens one unit at its start. Its follow-up segments
  stay in that unit.
- In a durable agent, each op for a message, a peer message or a heartbeat
  tick opens a fresh unit. A steer joins the running op. An interrupt ends
  the op and its unit.
- An inline delegation runs its calls in the unit of its parent.
- A shared call after the pivot meets a pivot-rule Ask. Under `Shadow` the
  run treats that Ask as approved. It counts the Ask in `pivot_asks` and
  opens the next unit, as an approval would.
- Under `Enforce` that Ask parks the call with a boundary reason, for
  example "point of no return: approving ends unit 3, and its 4 earlier
  steps can no longer be undone". The approval opens the next unit.

**The follow-up seed.** A follow-up op continues the unit of the op that
booked it, so booking a follow-up gives no fresh pivot budget. The booking
op writes `AgentState.followup_unit`. A unit that took any shared step
seeds `Committed`. A follow-up with no seed starts `Committed`. A seed
phase that the op cannot read starts `Breached`. The seed crosses
continue-as-new.

**Violations.** A violation is a step that broke its bound: a class above
the bound, or a role above the role that the gate read. Under `Shadow` it
counts in `violations`, raises the phase of the unit and demotes the tool.
[Demotions](#demotions) below says how an operator clears one.

**Peers.** A durable-peer Ask is one opaque step with the role P. It
commits the unit when its message goes out, also when no reply comes. A
refused send commits nothing. A run whose mandate is read-only applies the
receiver rule. It refuses each shared `Internal` call that is not Local.
Under `Shadow` the call runs and counts in `receiver_refusals`.

**Fan-out.** Under `Shadow` the fan-out runs its siblings as child
workflows, as it does with no opt-in. Each sibling that starts counts as
one opaque P step in the unit of the parent. Under `Enforce` the fan-out
bound is 1, so each delegation runs inline on the unit of the parent.

**The speculative rule.** A draw and a probe are speculative runs. They may
only dispatch a call that the harness can discard: a `HarnessVerified`
`Clean` call with the scope `ReadOnly` or `Internal`. Under `Shadow` each
other call runs and counts in `speculative_refusals`. A sweep or a draw
batch that may do more than read counts as one opaque step. Under
`Enforce` the activity denies the call with the reason
`reversibility::SPECULATIVE`, and a draw keeps only `ReadOnly` effects.

### Enforce mode (phase 2)

Under `Enforce` the gates act. The table layer, the pivot rule, the
pending gate, the reconcile, the fan-out bound of 1 and the speculative
rule each change a decision. A turn with no `classes` is denied with
"call the tool again". The
[gate of the phase 2 record](design/DESIGN-2972-2-unknown-outcome.md#10-gate-and-what-it-ships)
lists what phase 2 ships.

- The ceiling still defaults to `Off`. Raise it to `Shadow` or `Enforce`
  only after the workers of the previous release drain, and register
  `agent_tool_reconcile` on each worker first. An opted-in run then records
  the `agent_reversibility_unknown` patch, which an older worker does not
  know. The
  [drain order](upgrading/agent-unknown-outcome.md#drain-before-the-opt-in-or-a-ceiling-above-off)
  of the upgrade guide gives each step.
- A rollback below phase 2 is unsupported while any run carries the search
  attribute `agent_unknown_outcome`. An older worker drops
  `AgentState.unresolved`, so the pending gate lifts with no answer. The
  [rollback limit](upgrading/agent-unknown-outcome.md#no-rollback-below-phase-2-while-agent_unknown_outcome-is-set)
  says how to clear each run first.
- Turn `Enforce` on per task or per profile, and only from shadow data.
  The counters of [Counters and metrics](#counters-and-metrics) give the
  added approval load of an agent kind.
- The clamp stays until phase 3. A class whose basis is not
  `HarnessVerified` reads as `Irreversible`, whatever the tool declares. So
  an app tool that declares `Clean` still asks under the table.
- A tool-call or model-turn activity that reads a request mode that it
  does not know acts as `Enforce`, the strictest mode that it implements.

```rust
use std::error::Error;
use std::sync::Arc;

use autumn_harvest_agent::{AgentHarness, AgentModel, AgentTask, RevMode};

fn enforce(model: Arc<dyn AgentModel>) -> Result<(AgentHarness, AgentTask), Box<dyn Error>> {
    let harness = AgentHarness::new(model).reversibility_ceiling(RevMode::Enforce)?;
    let mut task = AgentTask::new("Send the weekly report.");
    task.reversibility = Some(RevMode::Enforce);
    Ok((harness, task))
}
```

### Counters and metrics

`AgentReport.reversibility` holds the counters of the whole run tree, the
fan-out children included. A durable agent adds the total of each op to
`AgentState.reversibility`, across ops and continue-as-new. The report is
`None` when the effective mode is `Off`. The state is `None` until the
first op whose mode is not `Off`, and an `Off` op after it adds nothing.
`RevCounters` counts:

- each call, by scope, declared class and basis, in `calls`, and its
  attended subset in `attended_calls`;
- the load that the reversibility terms add over the app layers, in
  `would_ask`, `would_deny`, `pivot_asks`, `speculative_refusals`,
  `receiver_refusals` and `pending_gates`. A call adds to one of them at
  most. When the pending gate and the pivot rule both ask, the call counts
  in `pending_gates` (issue #3028);
- the outcomes whose kind is `Unknown`, by cause, in `unknown` (issue
  #3028). Only a run that passed the `agent_reversibility_unknown` patch
  counts them;
- `units`, `opaque_steps`, `violations`, `unclassified_turns`,
  `unclassified_outcomes`, `shadow_starts` and `demotions_cleared`.

The [hub counters](design/DESIGN-2972.md#13-wire-shapes) define each count
and the rule of the added load. A count is skipped when it is zero, so a
`Shadow` run with no calls reports little more than `shadow_starts` and
`units`. The counters feed no gate.

The workflow emits the counters as the `harvest.agent.reversibility.calls`,
`harvest.agent.reversibility.would_ask`,
`harvest.agent.reversibility.would_deny`,
`harvest.agent.reversibility.events` and
`harvest.agent.reversibility.unknown_outcomes` counters. The last one has
the label `reason`, the cause of the outcome. The `mode` label is
`shadow` or `enforce`. No label holds a tool name, an agent kind or a run
id. `agent_loop` emits once at the end of its run. A durable op emits when
it opens and before it folds. The durable replay check gates each emit, so a replay
emits nothing. On SQLite, `SqliteRuntime::set_metrics` passes a recorder to
the workflows. The
[metric catalogue](telemetry.md#metric-catalogue-adr-0001-7) gives each
label.

### Demotions

A call whose live class is above the bound of its step is a violation
(issue #3005). The tool lied about its class. Each violation
counts in the unit and in total, and it demotes the tool:

- The run tree keeps a map from the tool key to its count of violations.
  A durable agent keeps the map in `AgentState.demoted`, and its total in
  `AgentState.violations`. So a demotion holds across ops, approvals,
  heartbeats and continue-as-new.
- The gate reads each later call of a demoted tool at the top cell
  `(External, Irreversible)`. A waiver of a demoted tool matches nothing.
- Only an operator clears a demotion, with the `demotion` answer route or
  `harvest agents demotion clear`. A control op, an overlay, a refine
  decision and a model turn cannot clear one.
- A clear names one entry and its count. The agent applies it at the start
  of its next op that is not `Off`. A stale count or a missing entry clears
  nothing and sets `last_error`. A clear keeps the entry with `cleared` set
  to its count, so the count never goes back. A stale clear then cannot
  erase a demotion that came after another clear. `RevCounters.demotions_cleared` counts each
  clear that applied.
- An op with no opt-in neither reads nor writes the map.

### Compensation of one token (phase 3)

The activity `agent_tool_compensate` runs the inverse of one undo token
at most once (issue #3038). Its input holds refs only: the root of the
run tree and the call. The harness reads the recorded forward call and
its token, then checks them before the inverse:

- The key of the token must equal the forward key of the recorded call.
- The tool must still compensate, and its effect must not be wider than
  the recorded effect of the forward call.
- A token with no `valid_until`, or a past one, gives `Expired`.

The inverse runs `Tool::compensate` under the recorded principal of the
forward call. `ToolContext::compensation_key` is then the undo key. The
result is a status with a fixed code, never tool text.

A re-dispatch of the activity, after a crash or a reclaim, gives
`InDoubt` and runs nothing. A failure of the inverse gives `InDoubt` with
no retry. A token built with `UndoToken::with_idempotent_inverse` opts
out of both: its inverse runs again after an earlier start, and a
transient failure retries up to three times. Declare it only when a
repeat under the undo key changes nothing.

The harness reads the forward call through its undo source (issue
#3046). Install one with `AgentHarness::undo_source`: pass
`postgres::Sources::new(pg)` on Postgres, or `sqlite::Sources::open(path)`
on SQLite. Without one, each compensation gives
`Refused { code: "undo_source_missing" }`, and the token stays open.

`UndoSource` is sealed, so only these two readers exist. An app reader
could return a copy from before an erasure, or a made-up principal. The
slot is apart from `refine_sources`. The reader keeps no cache and never
writes.

- The reader walks from the run of the call up its parent chain to the
  root. A ref outside the tree gives `not_in_tree`.
- A tombstone in any run of the chain gives `Erased`, before any payload
  is decoded. Erasure reaches only children on the same shard, so the walk
  also covers a child on another shard.
- A missing run or a history that retention deleted gives `Expired`.
- A failed read gives `source_unreadable`, and the token stays open. Give
  the Postgres reader the codecs of the workers. With other codecs, each
  read fails closed this way. A SQLite database in memory has no file, so
  it cannot serve undo.
- A ref with no recorded token gives `no_token`. A ref that matches tokens
  of two runs gives `call_ambiguous`.

### Live undo and the registry (phase 3)

An `Enforce` run that passed the phase 3 patch keeps a registry of each
call whose recorded outcome holds an undo token (issue #3041). A `Shadow`
run keeps none (issue #3052). The workflow rebuilds
it from history, so nothing new is recorded for it.

- Undo one call of a live run with the signal
  `reversibility::undo_signal(round, position, call_id)` and an
  `UndoRequest` payload. The run reads it before its next turn. The `undo`
  answer route delivers it under the answer grant (issue #3045), and
  [section 5](#undo-a-call-of-a-live-run-issue-3045) shows the paths.
- The undo covers the suffix from the newest call with a token back to
  the named call. It runs newest first, one `agent_tool_compensate` for
  each open token, and stops at the first status that is not a success.
  Only `Restored`, `AlreadyRestored`, `Fenced` and `NotLanded` are a
  success.
- The undo needs the unit of the named call to be open. After a pivot,
  or in a later unit, the whole undo is refused with
  `Refused { code: "unit_committed" }`, and no inverse runs.
- A token with no `valid_until` gives `Expired` and runs nothing. A
  settled token never compensates again.
- Before the next turn, the model reads a fixed-text note that starts
  with `reversibility::UNDO_NOTE_HEAD`. It names each call that the undo
  reached and its status, never the requester.
- The end of a probe or of a draw compensates each open token the same
  way, newest first. A cancel alone compensates nothing.

The registry lives in one run or one durable op. An undo signal that
arrives after the last turn stays unread. The post-terminal undo below
covers that case.

### Post-terminal undo of a run tree (phase 3)

The workflow `agent_compensation` undoes calls of a run tree after its
root ended (issue #3048). One run serves one tree, under the business id
`reversibility::compensation_workflow_id(root)`. The search attribute
`agent_compensation_of` names the root, so an operator can list the runs
of one tree.

- Ask with `postgres::undo_tree(pg, root, &request)` or
  `sqlite::undo_tree(rt, root, &request)`, and a
  `reversibility::TreeUndoRequest` that names calls by refs. The helper
  calls signal-with-start with `AllowDuplicate`. A second request attaches
  to the run in flight, and a request after its close starts a fresh run.
  The post-terminal route of issue #3049 sends the same signal-with-start
  under the answer grant, and stamps `requested_by`.
  [Section 5](#undo-calls-of-a-terminal-run-tree-issue-3049) shows it.
- The source run names its open tokens in `AgentReport.open_undos`. A run
  that failed or was cancelled has no report, so it admits no token.
- The admission refuses a root that still runs (`root_running`), a root
  that continued as new (`root_continued`), a root that moved shards
  (`root_migrated`) and a durable agent (`durable_agent`). A durable agent
  takes its undo through its live signal only.
- The admission refuses a root that has a parent with `not_root`. So one
  tree has one compensation run, and one fold of its statuses.
- A named call whose unit a pivot committed gives `unit_committed`. A
  token with no bound, or a past one, gives `Expired`.
- The undo of a named call covers the suffix of the open tokens of its
  run, newest first, and stops at the first status that is not a success.
- The admission folds the statuses of every earlier run of the tree. A
  restarted run never compensates a token that an earlier run settled.
- The run waits on the next request up to the latest bound that it
  admitted. At that close it records `Expired` for each call that no
  status settled, and deletes its remote copies. It never runs an inverse
  at the close.
- After 64 compensations the run continues as new and carries its fold.

A compensate that fails or times out for good gives `InDoubt`, because its
inverse may have landed. The same holds for a run that ends with no
recorded result, for example when its worker dies and an operator
terminates it. The next request starts a fresh run, and its admission
gives that token `InDoubt` and runs nothing. A person must then check the
target. An inverse built with `UndoToken::with_idempotent_inverse` runs
again after such a lost result. The input, the history and the report of the
run hold refs, statuses and timestamps only.

### Connect waits of a compensation (phase 3)

An inverse can need a connected account of the end user (issue #3050).
It returns `AgentError::authorization_required`, before it acts, as a
forward call does. The inverse runs under the recorded principal of the
forward call, never under a principal of the request.

- A live run that can wait parks the undo. So does a post-terminal undo
  that a person asked for through the route, which stamps `requested_by`.
  The harness sends one `AuthorizationNotice` through the `Delivery` of
  the worker, to the end user of the forward call.
- The notice names the signal `reversibility::undo_authorization_name(call,
  wait)` and the run that waits. Send `AuthorizationAnswer::Connected` on
  it through the `authorization` answer route. A generic signal route
  refuses the name with `403`.
- `Connected` runs the inverse again on a new activity, with
  `ToolContext::authorization_waits` one higher. Any other answer, or no
  answer in time, records `NeedsAuthorization`.
- A probe, an unattended run and an `undo_tree` call with no actor never
  wait. They record `NeedsAuthorization` and log it at `warn`.
- `NeedsAuthorization` leaves the token open. Connect the account, then
  ask for the undo again.
- A call waits at most `MAX_AUTHORIZATION_WAITS` times.

`pending_authorizations` does not list an undo wait. Read the notice
from the `Delivery`.

### Workspace undo (phase 3)

A call that moves the workspace head joins the registry too, with a link:
the head before the call and the head after it (issue #3043). History holds
both, so the call needs no token and no capture.

- A live undo of workspace calls moves the head once, back to the head
  before the oldest call of the suffix. That can be the head at the op
  start, of an older generation. No activity runs for it, and the next
  call loads that head.
- The newest link of the suffix must end at the head, and each older link
  must end where the next one starts. Otherwise the step gets
  `Refused { code: "not_tail" }`, and the head stays. An undo of a call
  that is not the newest never restores that call alone: its newer calls
  go with it.
- A workspace token takes no clock. The `retain` at the end of a durable
  op ends it. A later undo of it gets `Expired`, and the head stays.
  `AgentState::expired_undos` keeps the names, up to 256.
- The suffix needs an open unit, as each undo does. A confined sandbox is
  Local, so its undo stays open. Under the class clamp each other
  workspace tool is P, so its undo gets `unit_committed`.
- A workspace token is never admitted after its run or op ends. No
  retention pin exists, so a cross-op undo would read a deleted head.

### Undo of the built-ins that the harness runs (phase 3)

Each `Clean` built-in has an undo that the harness holds (issue #3044). The
undo has the fence `Fence::HarnessHistory`, and it needs no token.

- `schedule_followup`, `save_progress`, state memory and an inline
  `delegate` join the registry. The workflow keeps the state that the call
  changes, as it was before the call. A live undo puts that state back in
  workflow code. No activity runs, and nothing new is recorded.
- An undo of a `save_progress` call puts the earlier notes back. An undo
  of a state memory edit puts the earlier blocks back. An undo of a
  `schedule_followup` call puts the earlier booking back, or none.
- An undo of an inline `delegate` covers each call of its child, newest
  first. The state of a child ends with the child, so each child call
  reads `AlreadyRestored`. A child never undoes a call of its parent.
- A second undo of a restored call gets `AlreadyRestored`. So does a
  second undo of a workspace call.
- A follow-up that started ends the window of its booking. At the end of a
  durable op, each open held undo joins `AgentState::expired_undos`. A
  later undo of one gets `Expired`.
- The no-network microVM sandbox undoes through its workspace link.

### Proof of presence by key (phase 3)

A zombie forward can land after a readback, so a reconcile of a
compensable call counts only on proof by key (issue #3042). A compensable
call has a capture or an undo intent. Each other call keeps the reconcile
contract above. Record section 5.4 of
[`DESIGN-2972-3-compensation.md`](design/DESIGN-2972-3-compensation.md)
holds the rules.

- Declare `Tool::key_placement`. Only `ClientAssignedName`,
  `RemoteKeyLookup` and `Metadata { strongly_consistent: true }` let a
  reconcile prove absence or keep a token.
- Before a `NotLanded`, apply a fence under `ToolContext::fence_key`: a
  bump under `If-Match v0`, or a tombstone at the key name under
  `If-Absent`. Return `Reconciled::not_landed().with_absence(..)` with the
  state that you read. Another state reads as `Unknowable`.
- With a `Landed`, return the token with `with_undo` and the proof with
  `with_presence`: `Presence::key_name` for a name that holds
  `ToolContext::effect_key`, or `Presence::key_stamp` for a stamp of that
  key at the post-call version of the token. A token without the proof
  goes, and the call is P.
- Never infer presence from similar content or from an id in a result.

A compensation that gives `NotLanded` for a token with no remote fence
queues one readback. The run waits 1260 s before it ends, then compensates
the call again. A late landing is restored. Any other status logs a
warning for a person.

A durable op does the same before it ends, so a live undo in an op gets
its readback too. The op then takes 1260 s longer.

- The op sends its peer reply and delivers its answer first. So no sender
  waits on the readback.
- The op commits its state after the readback. The checkpoint comes after
  it too.
- An op that arrives during the wait stays in the inbox. It runs after
  the readback.
- An interrupt during the wait stops no readback. The next op drops the
  interrupt.
- A failed op runs its readback too, because the agent lives on.

### Remote fences (phase 3)

A tool that writes a target outside the workspace gets the class `Clean`
only with a fence (issue #3039). A fence is a predicate P that the target
enforces on the forward atomically. Every compensation branch leaves P
false for good, so a late forward never lands after an undo. Only two
kinds count:

- `Fence::VersionCas`: the target compares a write counter, and the
  forward carries `Precondition::IfMatch` at the captured version.
- `Fence::KeyedCreate`: the target creates only at an absent name, and
  the forward carries `Precondition::IfAbsent` at the name
  `ToolContext::effect_key`. The tombstone of a compensation goes at that
  name, so a longer name that only holds the key is no fence.

The capture checks the claim. A `Clean` capture with no fence, or with a
fence whose precondition does not match, records `Residue` and no fence.
These are no fence: a key dedupe with no pre-emption, a content-hash
`ETag`, a delete by id, a harness-side tombstone and any MCP server claim.

In `Tool::compensate`, call `reversibility::plan_fence` with the token,
the captured version and the version that the target holds now. Make the
write of its step under its guard, atomically, then report
`FencePlan::status`. A guard that failed gives `Conflict`, and nothing is
overwritten. A `KeyedCreate` tool keeps the name reserved after a delete.
The [phase 3 record](design/DESIGN-2972-3-compensation.md#54-compensation-and-undo-tokens)
holds the table of each branch.

### Conformance kit of the remote fences (phase 3)

The echo of a precondition catches wiring drift only. It cannot show
that a target enforces a fence atomically. The kit
`reversibility::conformance` proves it for one tool, in a test of the app
(issue #3040).

- Declare the fence with `Tool::fence`. The capture accepts only that
  fence, so a capture that claims another fence records none.
- Give a `FenceCase` with `Tool::fence_case`. Its function builds a fresh
  `CaseRig`: the tool over a `FenceTarget`, and the input of a forward.
- The `FenceTarget` reads the target, makes a write of another writer
  now, and arms a write that lands inside the next write of the tool.
- Call `conformance::check(&tool)` in a test. It runs five scenarios
  through the capture, effect and compensate paths of the harness. A
  forward after or under a concurrent write must fail and write nothing.
  An undo after or under a concurrent write must give `Conflict` and keep
  the bytes of the other writer. After an undo, the same forward must
  fail.
- `conformance::check_each` runs `check` for each tool of a list that
  declares a remote fence.

The startup lint lists a tool that declares a remote fence and gives no
case, with the code `no_fence_case`. The kit proves only what the target
of the case does. A case over a test double must model the guarded write
of the real target.

### The undo window and remote copies (phase 3)

A token lives for the undo window W of the worker (issues #3033 and
#3047). Set it with `AgentHarness::undo_window`. The default is
`DEFAULT_UNDO_WINDOW` (24 hours), and a value above `MAX_UNDO_WINDOW` (720
hours) is cut to the cap with a warning.

- W counts from the call. The capture gives the tool
  `ToolContext::undo_deadline`, the capture clock plus W.
- The effect and the reconcile set `valid_until` to the lower of the tool
  bound and their clock plus W. An earlier tool bound stays.
- `undo_window(Duration::ZERO)` keeps no token outside the workspace.

A `Remote` before-image is a copy of payload data in a third-party
system. Harvest erasure does not reach it, so its life is bounded:

- Give each copy an expiry at or before `ctx.undo_deadline`. The capture
  refuses a later one, or one with no expiry, as `capture_late_expiry`.
- A token whose copy expires after its `valid_until` is dropped, and the
  outcome counts the violation `late_expiry`.
- Declare `Tool::discards_before_image` and implement
  `Tool::discard_before_image` to delete one copy. A tool that does not
  is `Residue` at most when it keeps a copy.
- The harness deletes a copy under the context of the recorded call. It
  does so when it refuses the capture or drops the token, and when a
  compensation settles the token. An expired copy is skipped.

**Erasure.** Register the erasure hook on each process that serves the
erase route:

```rust,no_run
# use autumn_harvest_agent::{AgentHarness, postgres};
# fn example(pg: &postgres::PostgresAgents, harness: &AgentHarness) {
postgres::Discards::new(pg.clone(), harness.clone())
    .register()
    .keep();
# }
```

Each Postgres erase entry point then runs the hook for each execution
node, before the tombstone. The hook reads the history in the erase
transaction and deletes each recorded copy through its tool. Give the hook
the harness of the workers, so it holds each tool and the codecs. A copy
that it cannot delete is an `EraseFailure` of its node. It names the
locator and the expiry, so an operator can delete the copy by hand. A
history or an activity that does not decode is one failure too, and the
erasure goes on. A failed read fails the whole erasure, and a retry is
safe.

**Retention.** The source of a token must outlive W. Keep the history
retention at W or longer for the source workflow type, for
`agent_compensation` and for each tenant override that matches either. A
deleted source gives `Expired`. A legal hold extends retention, never the
window. A window of zero needs no retention for undo.

### Memory and claim undo (phase 3)

The memory store tool and `swarm_claim` compensate (issue #3051). Each
keeps its legacy key, so a crash re-run on a new worker still matches a
write that an old worker made. Record section 5.5 of
[DESIGN-2972-3-compensation.md](design/DESIGN-2972-3-compensation.md)
holds the rules.

- The memory tool compensates only on a store whose
  `MemoryStore::compensates` is true. `InMemoryMemoryStore`,
  `SqliteMemoryStore` and `PostgresMemoryStore` are. An app store must
  implement `apply_tracked` and `undo_edit` before it returns true. The
  defaults keep no token and refuse an undo.
- A tracked edit stamps its legacy key on the entry that it writes, in
  `MemoryBlock::writers`. The undo of an `add` removes only that entry. An
  `add` of text that is already there returns `Inverse::Discard`, and its
  undo leaves the older entry.
- The undo of a `replace` or a `remove` puts back the old text with its
  flow labels and its place. After a clear of the scope it gives
  `Conflict` and restores nothing.
- A re-run of a `replace` or a `remove`, and a re-run over the write of an
  old worker, keep no token. The edit still lands once.
- The undo of a claim releases it at its epoch, as the member of the
  forward session. A claim of an item that the member already held returns
  `Inverse::Discard`, so its undo keeps the older claim. The harness undoes
  the checkout in the workspace by a head move.

Issue #3052 lifts the class clamp. In a lifted run both tools read as
`Residue` and C, so a live undo of either compensates it. On a store that
does not compensate the memory tool keeps the role R, and a later undo of
an older call gets `unit_committed`.

### The lift of the class clamp (phase 3)

Until phase 3 the harness read each class below `Irreversible` as
`Irreversible`, unless its basis was `HarnessVerified` (issue #3052).
Phase 3 lifts that clamp in an `Enforce` run that passed the patch
`agent_reversibility_compensation`, on a worker whose undo window is above
zero. Any other run keeps the clamp, a `Shadow` run included, so it
records the same bytes as before. Section 5.5 of
[DESIGN-2972-3-compensation.md](design/DESIGN-2972-3-compensation.md#55-memory-compensation-and-legacy-keys)
records the rules as built.

- A class below `Irreversible` counts when the harness holds the undo, or
  when `compensates()` is true. A tool that compensates outside the
  workspace reads as `Clean` only with a remote fence that its capture
  binds. Otherwise it reads as `Residue`.
- A kept class is a C step, so it never counts as trusted R. A C step that
  returns no token is a violation: the unit commits or breaches, and the
  tool is demoted.
- A tool that declares a class below `Irreversible` and does not
  compensate still reads as `Irreversible`, and the lint lists it as
  `clamped`. Its declaration claims an undo that it cannot give. So a call
  of it that runs with no token is a violation too (R19). A read and a
  trusted R call claim no undo. `FnTool` has no `compensates` setter, so an
  `FnTool` that declares `Clean` or `Residue` breaks its bound at each
  call. Declare `Irreversible` for it, or write a `Tool` that compensates.
- Only a precondition that the target enforced lowers the class of a
  captured call below its bound. A missing echo keeps the bound and counts
  a violation.
- The `undo` answer routes and the post-terminal route reach each C step
  of an open unit.

Read the
[drain before the opt-in](upgrading/agent-compensation.md#drain-before-the-opt-in-or-a-ceiling-above-off)
in the phase 3 upgrade guide before you deploy. It also lists each struct
literal that breaks and the undo source that each worker installs. The
[phase 3 gate](design/DESIGN-2972-3-compensation.md#10-gate-and-what-it-ships)
lists what the phase ships.

### Imported MCP tools (phase 4)

Phase 4 lets an agent call the tools of another MCP server (issue #3067).
The server is untrusted. Its hints can only raise the class of a tool. Only
an operator manifest entry lowers one, and an imported tool is never
`Clean`. Section 5.1 of
[DESIGN-2972-4-mcp.md](design/DESIGN-2972-4-mcp.md#51-mcp-manifest) holds
the rules as built. Phase 4 adds no `WorkflowEvent` variant, no migration
and no patch id. A run that registers no imported tool records the same
bytes as before.

**Connect a server.** `McpImportClient` lists and calls the tools of one
server over an `ImportTransport`. Phase 4 ships no network transport, so
the operator writes one, for example over Streamable HTTP. Issue #3120
tracks a shipped HTTP transport. A transport does these things:

- It returns the JSON-RPC `result` of `tools/list` and `tools/call`. It
  reports each fault after the send as `TransportFault::NoAnswer`, so the
  outcome is unknown, never a success.
- It passes each `notifications/tools/list_changed` to
  `ListChanges::observe`. Give it the count of the client
  (`McpImportClient::list_changes`). It calls
  `ListChanges::session_started` at each new session, so the first list of
  that session checks the pins again.
- It checks the credentials of the principal in
  `ImportTransport::authorization`, and it sends nothing to the server
  there. A request returned there parks the call before the send.
- Each method is safe to drop at any await. The client drops it at the
  deadline.

A request with no deadline ends after one minute. Set
`McpImportClient::with_timeout` to the tool budget of the harness. Build
one `McpTool` for each listed tool with `McpTool::new`, and register it
with `AgentHarness::tool`. `McpTool::with_name` gives an alias when two
servers list the same name.

```rust,no_run
use std::sync::Arc;

use autumn_harvest_agent::AgentHarness;
use autumn_harvest_agent::mcp_import::{
    Bounds, ImportTransport, Manifest, McpImportClient, McpTool,
};

async fn import_crm(
    mut harness: AgentHarness,
    transport: Arc<dyn ImportTransport>,
    manifest: &Manifest,
) -> Result<AgentHarness, Box<dyn std::error::Error>> {
    let client = Arc::new(McpImportClient::shared("crm", transport));
    let listing = client.list_tools(&Bounds::default()).await?;
    for (tool, _definition) in listing.tools() {
        let adapter = McpTool::new(Arc::clone(&client), &listing, tool, manifest)?
            .with_name(format!("crm_{tool}"));
        harness = harness.tool(adapter.shared());
    }
    Ok(harness)
}
```

**With no entry.** An imported tool with no entry is
`(External, Irreversible)`. It is not retriable, and `idempotent()`,
`reconciles()` and `compensates()` are false. A server hint never lowers
it: `readOnlyHint: true` keeps the top cell, and `idempotentHint: true`
sets no flag. So under `Enforce` the table asks for each call, and under
`Shadow` it only counts the Ask. A draw or a probe under `Enforce` refuses
each imported tool, a pinned read included, because the speculative rule
admits a `HarnessVerified` `Clean` read only.

**Pin an entry.** The manifest holds one entry for each `(server, tool)`
pair. It comes from operator config (`Manifest::from_json`) or operator
code (`Manifest::load`), and no database table holds it. An entry sets the
`scope`, a `class` of `residue` or `irreversible`, and the flags
`idempotent`, `reconciles`, `retriable` and `trusts_refusal`. Load refuses
`clean`. An entry with `retriable` and `idempotent` is a trusted basis for
R, as a built-in on the fixed list is.

Each entry pins the SHA-256 digest of each canonical definition that it
names: the forward, the inverse and each read. Compute each pin with
`mcp_import::canonical::definition_digest` on the definition that the
server lists. An outside JCS tool can differ by one bit on a long decimal.
An entry applies only while each live definition matches its pin. A
server hint still raises a pinned scope. `openWorldHint: true` raises it to
`External`, and `readOnlyHint: false` or `destructiveHint: true` raises a
scope below `Write` to `Write`.

```rust
use autumn_harvest_agent::mcp_import::canonical::definition_digest;
use autumn_harvest_agent::mcp_import::{Manifest, ManifestError, Proof, Refusal};
use serde_json::json;

let member_schema = json!({
    "type": "object",
    "properties": {"team": {"type": "string"}, "user": {"type": "string"}},
    "required": ["team", "user"]
});
let add_member = json!({
    "name": "add_member",
    "description": "Add a user to a team.",
    "inputSchema": {
        "type": "object",
        "properties": {
            "team": {"type": "string"},
            "user": {"type": "string"},
            "idempotency_key": {"type": "string"}
        },
        "required": ["team", "user"]
    }
});
let remove_member = json!({
    "name": "remove_member",
    "description": "Remove a user from a team.",
    "inputSchema": member_schema.clone()
});
let get_member = json!({
    "name": "get_member",
    "description": "Tell whether a user is a member of a team.",
    "inputSchema": member_schema
});

let config = json!({"entries": [{
    "server": "crm",
    "tool": "add_member",
    "forward_digest": definition_digest(&add_member),
    "scope": "external",
    "class": "residue",
    "key_param": "idempotency_key",
    "inverse": {
        "tool": "remove_member",
        "inverse_digest": definition_digest(&remove_member),
        "scope": "external",
        "target_params": {"team": "$.args.team", "user": "$.args.user"}
    },
    "classify": {
        "tool": "get_member",
        "read_digest": definition_digest(&get_member),
        "params": {"team": "$.args.team", "user": "$.args.user"},
        "present": "member"
    }
}]});
let manifest = Manifest::from_json(&config.to_string()).expect("the manifest loads");
let entry = manifest.entry("crm", "add_member").expect("the pair has an entry");
assert_eq!(entry.proof(), Proof::Classify);

// A constant can name any object, so load refuses it as a target.
let mut constant = config.clone();
constant["entries"][0]["inverse"]["target_params"]["team"] = json!("ops");
let refused = Manifest::from_json(&constant.to_string());
assert!(matches!(
    refused,
    Err(ManifestError::Refused { refusal: Refusal::Constant { .. }, .. })
));
```

**Target params (R28).** An inverse names each of its arguments as a
target param. Each one maps only from `$.args.<ptr>`, from `$.key` (the
forward key, which needs a `key_param`), or from `$.result.<ptr>`. A
`$.result` target needs `requires_key_readback`, a forward `key_param` and
a `readback`. Load refuses a constant, model text, a free param, an unknown
root and an inverse with a wider scope than the forward.

**The proof of an inverse.** A target from `$.args` proves nothing about
the prior state, so an inverse needs one of two proofs. Without one, the
forward gates as `Irreversible` and its undo is `Unsupported`.

- An inverse of `$.args` and `$.key` targets needs a `classify` read. It
  names a read tool, its digest, its params and the `present` pointer into
  the structured result of the read. The adapter runs it in
  `agent_tool_effect`, before the send. An answer of `true` means that the
  target already holds the effect: the forward runs and mints a token that
  discards nothing. Its undo is `AlreadyRestored`. A read that fails, an
  answer of another shape and a re-run refuse the forward before the send.
  A `classify` read on an entry with a `readback` decides the token too.
- An inverse with a `$.result` target needs a `readback` by the forward
  key, at compensation. A target binds only when the structured result of
  the read holds the same value at the same pointer. A miss or a failed
  read gives `Unsupported`. Another value gives `Unsupported` and demotes
  the pair. The target is unconfirmed at the decision, so the table asks
  for the forward at any scope.
- Inverse arguments over 2048 bytes mint no token.

Only a run where phase 3 acts runs a read or mints a token: `Enforce`
under the patch `agent_reversibility_compensation`.

**Filled params.** The harness fills the param that `key_param` names with
the forward key of the call, `ToolContext::effect_key`. It fills the param
that `precondition_param` names with the precondition of the call, for
example `{"kind":"if_match","version":"v3"}`. The model does not see either
param, and a call whose model arguments set one is refused before the
send. The adapter does not capture, so today the effect route refuses a
precondition for it, and the precondition fill does not act yet.

**Failures.** The adapter maps each server error and each `isError` result
to `ErrorKind::Tool`, so the outcome is unknown. Only an entry with
`trusts_refusal` reads the JSON-RPC codes `-32700`, `-32600`, `-32601` and
`-32602` as `Refused`. A refusal before the send reached no server, so a
first start records `NoEffect`. After an earlier start, that start may have
sent the call, so the refusal is a refused re-run and its outcome is
unknown. A timeout of the client records the cause `tool_error`,
and it is unknown too. An answer of the server that asks for an
authorization came after the send, so it is unknown as well.

**Drift.** After a `tools/list_changed` the pair reads as top until a
recheck: `McpTool::refresh`, or the next call of the pair. The tool-call
activity checks a stale pair before it reads the class of an opted-in call,
so a notification for another tool raises no class. Call
`McpTool::refresh` once the transport sees the notification. A recheck
that finds a changed or missing definition demotes the pair to
`(External, Irreversible)` until a new pin. No listing lifts a demotion. A
new pin has a new `entry_digest`, so it applies. The demoted pairs live in
the client, so a restart forgets them, and its first list checks each pin
again. Each worker holds its own set. Each worker that lists a changed
definition demotes the pair. An undo demotion stays on the worker that ran
the undo. `McpImportClient::with_demotions` shares one set between two clients
of one server.

**The recorded digest.** In a run where phase 3 acts, the model-turn
activity records the `entry_digest` of each imported call with its class.
The workflow copies it into the request, and the call runs on
`agent_tool_effect`. When the live entry differs, the adapter refuses the
send with "call the tool again". An undo compares the recorded digest,
the digest of its token and the live digest.

- A mismatch gives `entry_digest_changed`. It settles the token, so the
  undo escalates, and it demotes the pair.
- A stale pair whose listing fails gives `entry_unchecked`. The token stays
  open, because nothing proves a change.
- A failed inverse demotes the pair too, on the worker that ran it only.

**Waivers.** An `mcp` waiver names the server, the tool on the server and
the `entry_digest`. A `native` waiver never matches an imported tool. A
drift or a new pin voids an `mcp` waiver, so the tool asks again. Under a
mandate, an `mcp` waiver of a tool with an alias is dropped, so the cell
can only rise.

**Run demotions.** The violation rule of phase 1 demotes an imported tool
in the run tree under its model name, not under its `mcp` key. Clear it
with `harvest agents demotion clear "$ID" --tool <name>`. A clear with
`--mcp` matches no entry of an imported tool yet, and a new pin does not
lift a run demotion. Issue #3119 tracks the fix.

**Export.** The other direction publishes a workflow to MCP clients. Its
[export hints](mcp-tools.md#export-hints-issue-3065) set
`destructiveHint`, `idempotentHint` and the class key on the MCP Tasks
route only.

Read the
[drain before an imported tool](upgrading/agent-mcp-import.md#drain-before-an-imported-tool-in-an-enforce-run)
in the phase 4 upgrade guide before you deploy. It also lists each struct
literal and signature that breaks. The
[phase 4 gate](design/DESIGN-2972-4-mcp.md#10-gate-and-what-it-ships)
lists what the phase ships.

### The write ledger (phase 5)

Phase 5 records each resolved write of the agent in an opt-in write ledger
(issues #3068 to #3077). A record holds codes, ids, times and keyed
digests only, never a payload. It streams to a sink of your SIEM under a
keyed chain. It is not a Ledger profile of `docs/ledger/`, which describes
SQL. Phase 5 adds no `WorkflowEvent` variant, no writer of
`harvest_events` and no patch id.

**Turn it on.** The ledger is off by default. The switch is an engine
option, so it works on both backends:

| Where | Call |
|---|---|
| Postgres | `HarvestBuilder::write_ledger(config)` |
| SQLite | `SqliteRuntime::set_write_ledger(Some(Arc::new(config)))` |
| `HarvestPlugin` | `HarvestPlugin::write_ledger(config)` |

`reversibility::ledger::write_ledger_config` builds the config. It names
the four write-path activities in `WRITE_PATH_ACTIVITIES`. The names are
reserved for a codes-only row of a terminal timeout or cancel, and no
engine path reads them yet. The root seals
the digest key of each run, so keep it outside the database.

```rust
use autumn_harvest::builder::HarvestBuilder;
use autumn_harvest::ledger_digest::LedgerRoot;
use autumn_harvest::write_ledger::LedgerCode;
use autumn_harvest_agent::reversibility::ledger::{
    WRITE_PATH_ACTIVITIES, write_ledger_config,
};

fn with_ledger(
    builder: HarvestBuilder,
    root: &[u8],
) -> Result<HarvestBuilder, Box<dyn std::error::Error>> {
    let root = LedgerRoot::from_bytes(root)?;
    let config = write_ledger_config(LedgerCode::new("root-2026")?, root)?;
    for name in WRITE_PATH_ACTIVITIES {
        assert!(config.is_write_activity(name));
    }
    Ok(builder.write_ledger(config))
}
```

Add `WriteLedgerConfig::with_export` to stream the rows. Without an export
the rows stay in the store.

**What the agent records.** With the switch on, each reversibility mode
writes rows, `Off` included. A row holds what history holds. With
reversibility `Off`, the outcome kind and the class are `null`.

- A resolved call of `agent_tool_call`, `agent_tool_effect` or
  `agent_tool_reconcile` stages one `call` row through
  `reversibility::ledger::stage_call`. The digest of the input covers the
  JSON bytes of the arguments, under the role `tool_args`. The digest of
  the output covers the result text that the model reads, under the role
  `tool_result`.
- A call with an unknown outcome and its reconcile record two rows.
- `agent_tool_compensate` stages one `compensation` row through
  `stage_compensation`. It names the compensated call and its status, and
  holds no digest. So a compensation run creates no key.
- A tool name or a call id that fails the id check records as `null`. The
  row still records.
- The row keeps the tool name only when the name resolves to a tool of the
  mandate that the harness knows. The model chooses the name, so an
  unknown name can hold personal data, and erasure never reaches a ledger
  row. A refused or unknown tool records the name as `null`.
- The waiver field stays `null`, because the activity input does not
  carry the waiver of the model turn.
- A terminal timeout or a cancel writes no row yet, on either backend.

A ledger write changes no decision. The engine stores the staged rows in
the transaction that completes the attempt, so a failed attempt and a
replay write none.

**Erasure.** Each digest is an HMAC under a random key of the run. Postgres
erasure destroys that key, and changes no ledger row. So the chain still
verifies. The live store and the root cannot recompute an old digest. A
backup, replica or WAL copy from before the erasure keeps the sealed key
until it expires (docs/audit-export.md). SQLite erasure destroys the key
in the same way. `SqliteRuntime::destroy_write_ledger_key`, or
`HarvestSqlite::destroy_write_ledger_key` under `HarvestPlugin`, destroys
the key of one run on its own.

[The write ledger](audit-export.md#the-write-ledger-of-agent-writes-epic-2972)
section of the audit export guide holds the fields, the OCSF shape, the
digest formula, the chain field order and the erasure rule. Read the
[write ledger upgrade guide](upgrading/agent-write-ledger.md) before you
turn it on. The
[phase 5 gate](design/DESIGN-2972-5-ledger-export.md#10-gate-and-what-it-ships)
lists what the phase ships.
