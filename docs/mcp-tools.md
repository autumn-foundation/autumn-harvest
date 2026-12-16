# MCP Tools — expose `#[workflow]`s to AI agents (issue #597)

AI agents are bad at long-running work: the MCP tool model is
request/response, so the moment a tool takes 20 minutes, needs to sleep until
tomorrow, or needs a human to approve a step, the connection dies and the
agent forgets. Harvest already solves the hard half — durable, crash-safe,
resumable workflows on Postgres with signals, updates, and durable timers.
This feature is the front door: a `#[workflow(mcp)]` opt-in that hands an
agent a workflow as a correlated set of MCP tools so it can **start** durable
work, **watch** it, and **steer** it — without the work being tied to the
agent's fragile, short-lived session.

Built on autumn-web's MCP layer (introduced in 0.6: autumn#1117 tool
exposure, autumn#1118 streaming): tools are served at `AppBuilder::mount_mcp("/mcp")` over
Streamable-HTTP JSON-RPC, and `tools/call` replays an in-process HTTP request
through the real, authenticated handler pipeline.

## Opt-in

**MCP tool exposure needs the plugin.** Use `autumn-harvest-plugin` with its
`mcp` feature, on Postgres or on SQLite. A bare `SqliteRuntime` has no HTTP
edge. There `#[workflow(mcp)]` has no effect: the workflow runs, and no tools
appear. A bare runtime logs a `WARN` at registration that names the workflow
(issue #2488). The plugin warns at build instead, as the next paragraph says.

**An unserved `mcp` flag logs one warning at build.** The plugin checks
every registered workflow, and each update of an `mcp` workflow. If one sets `mcp` and no MCP route is
mounted, the build logs one `WARN` that names them. Two cases trigger it: the
`mcp` feature is off, or the app calls neither `.mcp_tools()` nor
`.mcp_tasks()`. The workflows still run. Postgres and SQLite give the same
message (issue #2609).

Three pieces, each explicit:

```rust
// 1. Per-workflow opt-in (and optionally per-update):
#[workflow(mcp, description = "Review a document with a human approval gate")]
async fn document_review(ctx: &WorkflowContext, request: ReviewRequest) -> Result<String, String> { … }

#[update(workflow = "document_review", mcp)]
async fn set_deadline(_ctx: &WorkflowContext, req: DeadlineRequest) -> Result<String, String> { … }

// 2. Plugin-side route generation (cargo feature `mcp` on autumn-harvest-plugin):
HarvestPlugin::new()
    .workflows(vec![__autumn_workflow_info_document_review()
        .with_input_schema_fn(review_input_schema)])   // issue #373 schema => typed tool input
    .updates(updates![set_deadline])
    // api_with_auth (not plain `.api(...)`) is required in production: it
    // protects both the management API and every generated MCP tool
    // route's own HTTP path -- secure_mcp below only gates the /mcp
    // JSON-RPC envelope (see "Safety posture" below).
    .api_with_auth("/api/harvest", RequireApiToken::new(…))
    .mcp_tools()                                        // or .mcp_tools_at("/custom/prefix")

// 3. App-side MCP endpoint (autumn-web):
autumn_web::app()
    .plugin(…)
    // Also secure the /mcp JSON-RPC envelope itself (initialize/tools/list/
    // tools/call dispatch) -- both layers are needed.
    .secure_mcp(RequireApiToken::new(…))
    .mount_mcp("/mcp")
```

For `WorkflowInfo` values built outside the macro, use `.with_mcp()`.

A workflow with a `debounce` or `batch` policy is **excluded** from MCP
exposure (with a `tracing::warn!`), even when `mcp` is set: a deferred start
can return `202 Accepted` with no `execution_id` yet, which every generated
tool's "durable handle immediately" contract depends on.

Generated tool names can collide across two differently-named workflows
(e.g. workflow `invoice_status`'s start tool, `start_invoice_status`, is the
same string as workflow `start_invoice`'s status tool, `start_invoice_status`).
autumn-web's tool derivation keeps only the first registration on a name
collision and logs a `tracing::warn!` (never silent, but it *is* a partial
tool set — the losing registration's other, non-colliding tools would still
ship). Harvest's own collision check runs one step earlier and is stricter:
a colliding workflow (whichever loses the tiebreak, by registration order) is
**excluded** from MCP exposure entirely (its own `tracing::warn!`), rather
than partially shipped with one tool quietly missing from `tools/list`.

This Harvest-side check only compares Harvest-generated operation ids
against each other — it has no visibility into MCP tool names the host app
registers itself (via its own `AppBuilder::routes(...)` calls, before or
after `HarvestPlugin::build()` runs), since `AppBuilder` exposes no accessor
to introspect already- or later-registered routes. If a generated Harvest
tool name collides with an unrelated app-registered tool name, that
collision falls through to autumn-web's own `derive_tools` fallback above
(first-registered-in-the-final-route-list wins, warned, not silent) instead
of Harvest's whole-workflow exclusion. Avoid this by choosing workflow/update
names that don't collide with your app's other MCP tool names, or by
checking your app's full route list for `start_*`/`*_status`/`signal_*`/
`*_watch`/`*_update_*` name clashes before enabling `mcp_tools()`.

## Generated tool set (per workflow `foo`, mcp update `bar`)

| Tool (operation id) | Verb + route | Arguments | Semantics |
|---|---|---|---|
| `start_foo` | POST `{prefix}/workflows/foo/start` | `body` = workflow input | Starts a durable run, returns `{execution_id, workflow_name, workflow_id, state}` **immediately** — never blocks to completion |
| `foo_status` | GET `{prefix}/workflows/foo/{handle}/status` | `handle` | State, `current_details` breadcrumb, output/error, timestamps, `is_terminal` |
| `signal_foo` | POST `{prefix}/workflows/foo/{handle}/signal/{signal_name}` | `handle`, `signal_name`, `body` = payload | Async signal; unblocks `wait_for_signal`/`receive_signal`. `Idempotency-Key` header supported |
| `foo_update_bar` | POST `{prefix}/workflows/foo/{handle}/update/bar` | `handle`, `body` = update input | **Synchronous** request/response: validated, durably admitted, executed, result returned (default 30 s wait) |
| `foo_watch` | GET `{prefix}/workflows/foo/{handle}/watch` | `handle` | Streaming progress over MCP `notifications/progress`; terminates with the final state |

`foo_update_bar` validates and admits the update. The worker runs the
handler in its next decision cycle, and the tool returns the output. A handler
that panics or runs for more than 5 s records a failure, and the tool returns
that failure. A workflow task that waits on a timer does not wake for the
update, so the call times out.

`signal_foo` refuses a name under a reserved agent answer prefix, such as
`tool_approval:`, with `403` `reserved_signal_namespace` (issue #2972). It
checks before the handle lookup, on both backends, and writes one failed
audit row. An answer goes to the
[answer route](management-api.md#agent-answers-issue-2972) of its kind. The
tool set also leaves out each reserved workflow type, such as
`agent_compensation`, with a warning log.

`{prefix}` defaults to `{api_path}/mcp` (`/api/harvest/mcp` when no management
API is mounted); override with `mcp_tools_at`.

**The handle is the correlation token**: `start_foo` returns `execution_id`,
and every other tool takes it as the `handle` argument, so an agent can drive
a specific run across separate tool calls (and across separate sessions — the
handle is durable). A handle minted by one workflow is rejected by another
workflow's tools with the same 404 an unknown handle gets, so tools are not
an existence oracle across workflows.

## DAGs as MCP tools

A unified DAG (`unified-dag-execution`, on by default) is already a
`WorkflowInfo` under the hood — `#[dag]` lowers it onto a shadow companion
that `HarvestBuilder::dags()` auto-registers alongside ordinary workflows.
Opt one into MCP the same way:

```rust
#[dag(schedule = "0 2 * * *", mcp)]
fn daily_etl(dag: &mut DagBuilder) { … }
```

A DAG's tool set is a **subset** of an ordinary workflow's — exactly three
tools, `start_daily_etl`, `daily_etl_status`, `daily_etl_watch`:

- **No `signal_{dag}`, no update tools.** The generated level-walking DAG
  handler never waits on a signal and DAGs have no update handlers, so both
  are omitted rather than shipped as dead tools.
- **`start_{dag}` preserves the DAG trigger contract.** Unlike an ordinary
  workflow's `start_foo` (which delegates to the generic `start_workflow`
  path), a DAG's start tool routes through the same `trigger_dag_run` handler
  `POST /dags/{name}/trigger` uses — so admission gates and the DAG's
  `max_active_runs`/paused enforcement apply identically to an
  MCP-originated start. This matters: `start_workflow` has no notion of
  either, and would silently let an agent spawn more concurrent DAG runs than
  the operator-configured policy allows.

`status`/`watch` need no DAG-specific handling — they already work by
execution id regardless of whether it names a plain workflow or a DAG run.

## Typed input schema — no second schema

`start_foo`'s `inputSchema` embeds the workflow's published JSON Schema
(issue #373, `with_input_schema_fn` / `with_schemas::<I, O, E>()`) as a
self-contained `$defs` component:

```json
{ "type": "object",
  "properties": { "body": { "$ref": "#/$defs/HarvestMcpInput_foo" } },
  "required": ["body"],
  "$defs": { "HarvestMcpInput_foo": { "type": "object", "properties": { … } } } }
```

Start input is additionally validated against that schema at the tool edge
(400 with structured violations) before any storage access. Workflows without
a published schema get a permissive object schema. Update tools currently
publish a permissive schema carrying the Rust input type hint in the tool
description (schema publishing for updates is a follow-up).

An mcp update declared with `#[update(workflow = "…", validator = …, mcp)]`
has its validator run before admission: an invalid payload is rejected
(`422` with `{"error": "update rejected by validator", "reason"}`) instead
of becoming durable history that then runs or fails deep inside the
workflow.

## Streaming progress (`foo_watch`)

The watch tool returns SSE that autumn-web's MCP layer projects onto the
Streamable-HTTP channel as `notifications/progress` messages (client must send
`Accept: application/json, text/event-stream` and a `params._meta.progressToken`).
Frames are pushed by the shard's LISTEN/NOTIFY `harvest_events` channel — no
busy-polling anywhere:

- progress frames: `{"progress": <n>, "message": <current_details | state>}` —
  publish meaningful breadcrumbs from workflow code with
  `ctx.set_current_details("step 2/5: …")`;
- terminal frame (`event: result`): `{"state", "output", "error"}` — becomes
  the final id-correlated `tools/call` result.

An already-terminal run yields the result frame immediately.

## Durability & determinism

- A workflow started via an MCP tool is an ordinary Harvest execution: it
  survives daemon restarts, the agent does not need to stay connected for
  activities to run or durable timers to fire, and a new process on the same
  database resumes it (integration-tested in
  `crates/autumn-harvest-plugin/tests/mcp_tools_integration.rs`).
- MCP exposure is strictly an HTTP-edge concern. The `mcp` flag is never
  consulted by core execution: no new `WorkflowEvent` variant, no migration,
  no replay surface. Nothing about MCP runs inside the deterministic workflow
  body.
- All four handle-taking tools transparently follow a `ContinuedAsNew`
  successor chain (the same chain-following `GET /workflows/{id}/result`
  uses, issue #527) — a handle for a run that continued itself keeps
  working. `foo_status`/`foo_watch` report the eventual successor's real
  state/output/error, never the sealed predecessor's dead-end
  `CONTINUED_AS_NEW` sentinel; `signal_foo`/`foo_update_bar` resolve to the
  live successor's execution id before delegating, so a signal or update
  sent against the original handle still reaches the running workflow
  instead of failing against a terminal predecessor.

## Safety posture

- **Opt-in only, twice.** Only `mcp`-flagged workflows/updates surface, and
  only when the embedder calls `mcp_tools()`. There is no expose-all firehose
  for workflows: autumn-web's `expose_all_as_mcp` hatch is read-only
  (GET-only) by design and never picks up the mutating workflow tools.
- **Annotations.** Read tools (`_status`) carry `readOnlyHint: true`; the
  mutating tools carry `readOnlyHint: false`. Known gap: the mutating
  workflow tools carry no literal `destructiveHint`. autumn-web (still as of
  0.12.0) derives it from the HTTP verb unless a route carries an
  `#[agent_operable]` authority grant. Without a grant, only DELETE routes
  get `destructiveHint: true`. The generated tool routes are POST and attach
  no grant: `ApiDoc::agent_authority` stays `None`. A `compensable` or
  `irreversible` grant would emit the hint. MCP reads a missing
  `destructiveHint` as `true`, so the gap fails safe. The
  [MCP Tasks route](#export-hints-issue-3065) emits both hints and the
  declared class
  ([question 27](design/DESIGN-2972-4-mcp.md#11-open-questions)).
- **Auth principal.** `tools/call` forwards the caller's credentials
  (authorization/cookie headers, resolved client identity) into the replayed
  in-process request, so the tools run under the same authenticated principal
  as any HTTP call. The generated tool routes fail closed (runtime not
  started) before startup completes, regardless of auth configuration.
  **Two auth layers, both worth configuring:** `secure_mcp(...)` gates the
  `/mcp` JSON-RPC envelope itself (`initialize`/`tools/list`/`tools/call`
  dispatch); `HarvestPlugin::api_with_auth(path, middleware)` additionally
  applies the *same* middleware directly to every generated tool route's own
  HTTP path (issue #597 code-review hardening — the tool routes are
  registered via `AppBuilder::routes(...)`, not `nest()`, so without this a
  caller could bypass `secure_mcp` entirely by hitting a tool's route path
  directly instead of going through `/mcp`). Configure `api_with_auth`
  wherever the management API needs a credential and MCP tools are also
  enabled. With `.api(path)` (no auth), the mutating tool routes fail closed
  with `401` outside the `dev` profile (issue #1802). That includes a
  `tools/call` that `secure_mcp` admits, unless the caller has an admin
  session. They stay open in `dev` and under
  `allow_unauthenticated_mutations()`. Read tools stay open. A scoped API
  token does not authorize these routes, because the token layer wraps only
  the nested management router. **`secure_mcp`
  alone is not enough**: `HarvestPlugin` cannot detect or intercept it (it's
  configured on the outer `AppBuilder`, after `Plugin::build` returns), so
  enabling `mcp_tools()` without also configuring `api_with_auth` logs a
  `tracing::warn!` at startup naming this exact gap. `secure_mcp` does not
  gate a generated route's own path.

## MCP Tasks (issue #2005)

A tool call can take longer than the client tool timeout, often 60 s. The
`io.modelcontextprotocol/tasks` extension (MCP 2026-07-28) fixes this. The
server answers `tools/call` with a task, and the client polls for the result.
`mcp_tasks()` serves each `#[workflow(mcp)]` workflow as a task:

```rust
HarvestPlugin::new()
    .workflows(vec![__autumn_workflow_info_document_review()])
    .api_with_auth("/api/harvest", RequireApiToken::new(…))
    .mcp_tasks()                       // or .mcp_tasks_at("/custom/tasks")
```

autumn-web's `/mcp` endpoint cannot dispatch the `tasks/*` methods. So
Harvest serves its own JSON-RPC route at `{tools prefix}/tasks`, default
`/api/harvest/mcp/tasks`. Point a Tasks-capable MCP client at that URL. The
route does not need `mcp_tools()` or `mount_mcp`.

| Method | What Harvest does |
|---|---|
| `initialize`, `server/discover` | Advertise `capabilities.extensions["io.modelcontextprotocol/tasks"]`. A 2025 `initialize` does not get it. |
| `ping` | Answer an empty result. |
| `tools/list` | One `start_{wf}` tool for each MCP workflow. Its `inputSchema` is the same as on `/mcp`. Its annotations follow the [export hints](#export-hints-issue-3065). |
| `tools/call` | Start the run. A client that declares the extension gets a `CreateTaskResult` (`resultType: "task"`). Any other client gets the plain start handle. |
| `tasks/get` | Read the run and return the `DetailedTask`. |
| `tasks/update` | Deliver each `accept` answer as a signal. |
| `tasks/cancel` | Cancel the live run. |

Each result carries `resultType`, as the 2026-07-28 revision requires. The
`server/discover` and `tools/list` results are cacheable: `ttlMs` is 60000,
`cacheScope` is `private`, and `_meta` holds the server identity on discovery.

**Headers.** A gateway can route or authorize on the Streamable HTTP
headers, so the route checks them against the body before it acts. A
`MCP-Protocol-Version`, `Mcp-Method` or `Mcp-Name` header that differs from
the body gets `400` and `-32020`, and a `=?base64?…?=` name is decoded first.
A 2026-07-28 request must carry all three. An older request may omit them.
A version that the route does not serve, in the header or in `_meta`, gets
`400` and `-32022`. A
2026-07-28 request must also carry `io.modelcontextprotocol/protocolVersion`
and `io.modelcontextprotocol/clientCapabilities` in `_meta`, or it gets `400`
and `-32602`. A 2026-07-28 request for an unknown method gets `404`.

A `tasks/*` call needs the extension in its own
`params._meta["io.modelcontextprotocol/clientCapabilities"]`. Without it, the
call gets HTTP `400` with error `-32021`. The extension is defined for
2026-07-28 only, and the 2025-11-25 task API is not wire-compatible. So a
request with an older `protocolVersion` never gets a task, and its `tasks/*`
call gets `-32021` too.

**The task is the run.** The task id is the execution id. Each read derives
the task from the execution row, so no task state is stored and a restart
loses nothing. A retry or continue-as-new chain is followed to the live run.

| Run state | Task status | Payload |
|---|---|---|
| `COMPLETED` | `completed` | `result`: a `CallToolResult` with the output, `isError: false` |
| `FAILED` with no retry left, `TIMED_OUT` | `completed` | `result`: a `CallToolResult` with the error, `isError: true` |
| `CANCELLED`, `TERMINATED` | `cancelled` | `statusMessage`: the cancel reason |
| Live, parked on `wait_for_signal` | `input_required` | `inputRequests`: one `elicitation/create` for each wait |
| Live, parked only on a reserved agent answer, such as `tool_approval:...` | `working` | `statusMessage`: `waiting for an agent answer: <name> (answer it on <route>)` |
| Live, any other wait | `working` | `statusMessage`: the `current_details` text |

The `result` holds the stored output. With a payload codec, the output is
decoded only for a caller that the read-path gate admits: the
`decode_payloads_on_read` opt-in plus an admin session (issue #608). Any
other caller sees the stored bytes, as on `{wf}_status`.

A workflow error is a tool error, as the spec requires. Harvest never reports
`failed`, so a client does not treat a business error as a protocol fault and
retry it.

**Crash-safe create.** A client that retries `tools/call` sends the same
start key. Put it in the `Idempotency-Key` header, or in
`params._meta["io.autumn-harvest/idempotencyKey"]`. The header wins. The
start then dedups as in issue #808, and the retry gets the same task. A call
with no key starts a new run each time.

**Input.** The awaitables replay (issue #615) finds each parked
`wait_for_signal`. Each wait gets the key `{run id}:signal:{name}:{n}`, where
`n` is the id of the last history event when the run parks. A later wait,
also one after a timeout, comes after a new event, so it gets a new key. An
unrelated event during the wait gives the wait a new key too. The old key
is then not open.

The elicitation asks for one required string field, `payload`, with the
signal payload as JSON text. Text that is not JSON is sent as a JSON string.
An `accept` answer without that string field gets `-32602`, and the wait
stays open. The key is also the signal idempotency key, so a retried answer
is a no-op.

- Harvest ignores an answer to a key that is not open.
- A `decline` or `cancel` answer gets `-32602`, and the wait stays open.
  Use `tasks/cancel` to stop the task.
- A payload that the signal refuses, for example by its schema or size cap,
  gets `-32602` with the reason in `data`.
- A client must declare form-mode `elicitation` (an empty object, or one
  with `form`) in its client capabilities to get `inputRequests`. Without it, the task reads as `working`, and
  `statusMessage` names each signal. Such a client can use `signal_{wf}`.
- A wait under a reserved agent answer prefix, such as `tool_approval:` or
  `tool_authorization:`, is never an elicitation (issue #2972). The status
  message names it and its answer route. `tasks/update` refuses an answer to
  it with `-32602`. The `data` holds the error code
  `reserved_signal_namespace` and the answer route, and the call stays
  parked. One failed `workflow.signal` audit row records the attempt. Send
  the answer to the [answer route](management-api.md#agent-answers-issue-2972)
  of its kind. `signal_{wf}` refuses the name with `403` too.

The route caches the replay result for each run and history position. So a
fast poll of a parked run does not replay it again.

**TTL.** `ttlMs` is `null` while the run is live. After the run ends, `ttlMs`
runs from `createdAt` to the time that retention can delete the row of the
task id. With no retention, it stays `null`. Retention guards that row only
while a row with the same workflow name and business id lives. A retry gets
a new business id, and a continue-as-new to another workflow type gets a new
name. Then `ttlMs` counts from the last end among the rows that share the
name and business id of the first row, with its retention. It can be set
while the chain still runs. After the run is deleted, `tasks/get` answers
`-32602` "Task not found". `pollIntervalMs` is 5000.

**Limits.**

- A `#[dag(mcp)]` DAG is not served. Its trigger takes no start key, so a
  retried create could start a second run.
- A debounced or batched workflow is not served, as on `/mcp`. A tool-name
  collision among the other `/mcp` tools does not drop a workflow here,
  because this route exposes only `start_{wf}`.
- Only a signal wait is `input_required`. An update wait and an
  `await_condition` park read as `working`, because no history marks them.
- Harvest does not push `notifications/tasks`. Poll `tasks/get`.
- A continue-as-new to a workflow that is not an MCP workflow leaves the
  catalog. `tasks/get` still reads the run, but `tasks/update` and
  `tasks/cancel` answer `-32602`.
- An operator reset seals the source run as `TERMINATED`. A task that had
  failed or timed out keeps that end and its error text, from history. A
  reset of a live run reads `cancelled`. The task never follows the fork.
- An operator rerun that reuses the business id seals the ended run as
  `CONTINUED_AS_NEW`. The task keeps the status and result that the run had,
  from its last history event, and does not follow the new run.

**Auth.** The route takes the layers of a mutating tool route:
`api_with_auth`, the custom-role gate, the read-only role gate, the
fail-closed mutation gate (issue #1802) and the tenant refusal (issue #1977).
Every method on the route counts as a mutation, because the route can start
and cancel runs. So a read-only principal cannot poll a task either. The
route takes `application/json` only. A browser cannot send that cross-site
without a CORS preflight. A browser `Origin` must also pass the check of
autumn-web's own `/mcp`: the same origin on a trusted host
(`security.trusted_hosts`, plus the loopback names outside `prod`), or an
origin in `cors.allowed_origins`. Any other origin gets `403`, which stops
DNS rebinding.

A task is not bound to the caller that created it. Any caller that passes
these layers can read, answer or cancel a task whose id it knows, as with
the `signal_{wf}` tool. The id is unguessable, but the management API shows
it. Two callers with mutate rights on one run can also block each other's
answers, for example with a signal that claims the next input key.

### Export hints (issue #3065)

Each `start_{wf}` tool in the `tools/list` result of this route carries
three literal annotations. Three optional arguments of `#[workflow(mcp)]`
set them:

```rust
#[workflow(mcp, reversibility = "residue", additive_only, idempotent)]
async fn add_member(ctx: &WorkflowContext, request: AddMember) -> Result<(), String> { … }
```

| Field | With no argument | Changed only by |
|---|---|---|
| `annotations.readOnlyHint` | `false` | nothing: a start always writes |
| `annotations.destructiveHint` | `true` | `additive_only`, which gives `false` |
| `annotations.idempotentHint` | `false` | `idempotent`, which gives `true` |
| `_meta["io.autumn-harvest/reversibility"]` | not sent | `reversibility`, which sends `clean`, `residue` or `irreversible` |

- `additive_only` means that a start never overwrites or deletes existing
  data. That is what MCP means by `destructiveHint: false`.
- `idempotent` means that a repeated start with the same input has no
  effect beyond the first start.
- The class is a claim of the workflow author, and no analyser proves it.
  So it sets neither hint. A `clean` workflow can overwrite data and restore
  it, so the class does not prove `additive_only`. A compensable workflow
  can create a new object on each start, so the class does not prove
  `idempotent` either.
- A client that does not read the `_meta` key sees only the hints. A tool
  with no class sends no `_meta` object.
- Each flag is bare or a boolean literal. The macro refuses each argument
  without `mcp`, a second copy, and a class outside the three.
- A DAG is not on this route, and it declares no hints.
- The workflow-tool route on `/mcp` does not emit these hints. autumn-web
  builds its annotations, so each `start_{wf}` there carries `title` and
  `readOnlyHint: false` only. MCP reads that as destructive and not
  idempotent, so the gap fails safe. The test
  `a_workflow_tool_with_no_class_is_destructive` (issue #3066) asserts that
  each hint and the class key are absent there. See
  [question 27](design/DESIGN-2972-4-mcp.md#11-open-questions).

## Calling a remote MCP task (issue #2006)

The sections above serve Harvest workflows to MCP clients. The other
direction, a workflow that calls a task on a remote MCP or A2A server, is
in [Remote MCP and A2A tasks](remote-tasks.md).

## Importing the tools of another MCP server (issue #2972)

An agent can also call the tools of another MCP server as its own tools.
That server is untrusted, so each imported tool enters at the top class
`(External, Irreversible)`. Its `readOnlyHint`, `idempotentHint` and other
hints can only raise that class. Only an operator manifest entry, pinned to
the digest of each definition, lowers it. A changed definition demotes the
tool until a new pin. The
[agent guide](agent-adapter.md#imported-mcp-tools-phase-4) shows how to
connect a server and pin an entry. The
[phase 4 record](design/DESIGN-2972-4-mcp.md#51-mcp-manifest) holds the
rules.

## Testing

- No-DB JSON-RPC surface tests: `crates/autumn-harvest-plugin/tests/mcp_tools_http_tests.rs`.
- Full agent flow + restart survival (Docker/testcontainers):
  `crates/autumn-harvest-plugin/tests/mcp_tools_integration.rs`.
- No-DB MCP Tasks route tests: `crates/autumn-harvest-plugin/tests/mcp_tasks_http_tests.rs`.
- MCP Tasks lifecycle (Docker/testcontainers):
  `crates/autumn-harvest-plugin/tests/mcp_tasks_integration.rs`.
- Example: `crates/autumn-harvest-plugin/examples/mcp_tools_quickstart.rs`
  (`cargo run -p autumn-harvest-plugin --example mcp_tools_quickstart --features mcp`).
