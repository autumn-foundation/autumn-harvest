# Pairing a write tool with its compensation (undo) tool: native harness tools and external MCP servers

Scope note. Research date 2026-12-07. The repo was read at its current checkout and not modified. "Shipped" means it is in a released spec, API or crate. "Proposal" means an open or closed PR/SEP, a community draft, or a paper prototype.

## Q0. What the repo has today (native `Tool` trait, MCP surfaces, saga helper)

### Takeaway
The agent harness has no MCP *client* that imports external tools as `Tool`s. MCP code in the repo is (a) a server that exposes Harvest workflows as MCP tools and (b) a workflow-level remote-task client. The `Tool` trait has an `effect()` class but no reversibility or compensation hook. The engine already has a durable `Saga` helper for workflow code, which is the natural place to anchor compensation.

### Cited Findings
- `ToolEffect` is `ReadOnly < Internal < Write < External`, ordered so `effect <= Internal` reads as "safe for an unattended run". There is no reversibility axis. — `crates/autumn-harvest-agent/src/tool.rs:17-32`
- `Tool` has `name`, `description`, `input_schema`, `execute`, `effect` (default `Write`, "a tool gets less trust only when it says so"), `labels`, `interruptible` (default `false`, "a side effect may be half done"), `uses_workspace`, `definition`. No `compensate`, no undo token, no link to another tool. — `crates/autumn-harvest-agent/src/tool.rs:134-188`
- `ToolContext` already carries a durable idempotency key: "`run_id`, `step` and `call_id` together are an idempotency key. A call that was in flight at a crash runs again, and the key lets the tool see that." — `crates/autumn-harvest-agent/src/tool.rs:56-61`
- Policy is by tool name, then by `ToolEffect`, then allow. An unknown tool falls to the `unknown` rule. If no `unknown` rule is set, `decide_now` maps `None` to `ToolDecision::Allow`. — `crates/autumn-harvest-agent/src/policy.rs:90-99`, `:164-175`
- `mcp_tools.rs` is a *server-side* module. It "Maps each mcp-flagged workflow onto a set of MCP tools" (`start_{wf}`, `{wf}_status`, `signal_{wf}`, `{wf}_watch`, `{wf}_update_{name}`). — `crates/autumn-harvest-plugin/src/mcp_tools.rs:1-11`
- `ToolKind::is_mutation` classifies `Start`/`DagStart`/`Signal`/`Update` as mutations for the read-only operator role. It is a binary classification with no undo pairing. Note that `start_{wf}` and a cancel/terminate path are a natural pair, but no tool is generated for cancel. — `crates/autumn-harvest-plugin/src/mcp_tools.rs:98-135`
- The MCP Tasks route advertises every tool with `"annotations": {"readOnlyHint": false}` and no other hint. — `crates/autumn-harvest-plugin/src/mcp_tasks.rs:1199-1213`
- The only MCP *client* is `HttpRemoteTasks`: "MCP: `tools/call` with the Tasks extension, then `tasks/get`," for protocol `2026-07-28`. It is called from a workflow via `RemoteTaskCall::mcp(server, tool, arguments, timeout)`, not from the agent harness. — `crates/autumn-harvest-plugin/src/remote_tasks.rs:1-20`; `crates/autumn-harvest/src/remote_task.rs:55-85`
- The remote-task client already sends a durable idempotency key in `_meta` under `io.autumn-harvest/idempotencyKey`, and in an `Idempotency-Key` header. This is a precedent for a vendor `_meta` namespace. — `crates/autumn-harvest/src/remote_task.rs:404-433`; `crates/autumn-harvest-plugin/src/remote_tasks.rs:14-15`
- A `grep` of `crates/autumn-harvest-agent/src` finds no `mcp`, `remote_task` or JSON-RPC reference. The harness has no import path for external MCP tools today. — repo search, this session.
- `Saga::step(step, compensate)` pushes a compensation closure that receives the forward step's `T` output. On a later failure the closures run LIFO. — `crates/autumn-harvest/src/saga.rs:120`, `:180-200`, `:274`
- Saga docs: "**Cancellation does not auto-compensate.**" The author calls `compensate_all` explicitly. — `crates/autumn-harvest/src/saga.rs:30-48`
- Saga docs: "Compensation closures are re-registered on **every** workflow replay ... **Compensation activities must therefore be idempotent.**" Good: "release by ID". Bad: "release most-recent". — `crates/autumn-harvest/src/saga.rs:50-64`
- Saga replay contract: the closure gets the forward `T` "returned from the recorded `ActivityCompleted` event". Side effects directly inside the closure "will break replay". — `crates/autumn-harvest/src/saga.rs:66-72`

### Inferences
- The Saga contract already answers the durability question for workflow code. A compensation's inputs must be derivable from the recorded forward result, and the compensation must be an activity keyed by a stable id. An agent-harness design should reuse this contract and not invent a second one.
- The `ToolEffect` default of `Write` and the "less trust only when it says so" stance fit a reversibility default of "irreversible unless declared".
- Because no MCP import path exists yet, the reversibility metadata for external tools can be designed into the import adapter from day one. No legacy hints need to be honored.
- The unknown-tool default of `Allow` (when no `unknown` rule is set) is worth checking before external tools are imported. An imported tool with an unknown class should probably fail closed.

### Gaps
- `docs/saga.md` and `docs/remote-tasks.md` were not read in full. The crash-safety section of `docs/remote-tasks.md` may already state how a remote call's result is recorded.

## Q1. Does MCP (or OpenAPI, Google AIP, etc.) link a tool to its inverse?

### Takeaway
No released MCP revision links tools or carries reversibility. The latest released revision is `2026-07-28`. Its `ToolAnnotations` still has only `readOnlyHint`, `destructiveHint`, `idempotentHint` and `openWorldHint`, all explicitly untrusted hints. The one SEP that proposed `reversibleHint` (SEP-1984) was closed unmerged in September 2026. The closest prior art outside MCP is the OpenAPI Link Object (a design-time response-to-operation link with runtime expressions) and Google AIP-164 (soft delete plus `Undelete` with a purge window). Neither guarantees the link works.

### Cited Findings
**MCP spec (shipped)**
- The draft schema sets `LATEST_PROTOCOL_VERSION = "2026-07-28"`. — [schema/draft/schema.ts](https://raw.githubusercontent.com/modelcontextprotocol/modelcontextprotocol/main/schema/draft/schema.ts)
- `ToolAnnotations` (2025-11-25 and draft): `readOnlyHint` "does not modify its environment" (default false). `destructiveHint` "may perform destructive updates ... If false, the tool performs only additive updates" (default true). `idempotentHint` "calling the tool repeatedly with the same arguments will have no additional effect" (default false). `openWorldHint` (default true). No reversibility, undo or compensation field exists. A grep of both schemas for undo, revers*, compensat* and rollback finds nothing. — [schema/2025-11-25/schema.ts](https://raw.githubusercontent.com/modelcontextprotocol/modelcontextprotocol/main/schema/2025-11-25/schema.ts); [draft schema.ts](https://raw.githubusercontent.com/modelcontextprotocol/modelcontextprotocol/main/schema/draft/schema.ts)
- Draft schema note: "all properties in `ToolAnnotations` are **hints**. They are not guaranteed to provide a faithful description of tool behavior ... Clients should never make tool use decisions based on `ToolAnnotations` received from untrusted servers." — [draft schema.ts](https://raw.githubusercontent.com/modelcontextprotocol/modelcontextprotocol/main/schema/draft/schema.ts)
- Tools page: "clients **MUST** consider tool annotations to be untrusted unless they come from trusted servers." — [MCP draft spec, Tools](https://modelcontextprotocol.io/specification/draft/server/tools)
- `_meta` keys use a prefix in reverse DNS notation. "Any prefix where the second label is `modelcontextprotocol` or `mcp` is **reserved**." A vendor key such as `io.autumn-harvest/compensation` is therefore legal. — [draft schema.ts](https://raw.githubusercontent.com/modelcontextprotocol/modelcontextprotocol/main/schema/draft/schema.ts)
- `outputSchema` and `structuredContent` are shipped: "Servers **MUST** provide structured results that conform to this schema. Clients **SHOULD** validate." This gives a typed id that a parameter mapping can point at. — [MCP draft spec, Tools](https://modelcontextprotocol.io/specification/draft/server/tools)
- Non-normative "Stateful Tools" guidance: "The protocol has no concept of a state handle; from the wire's perspective a handle is an ordinary string in a tool result and an ordinary argument to subsequent tool calls." Its example is `create_basket` → `basket_id` → `add_item(basket_id)`. It advises that "the server's retention policy should be stated in the creation tool's description." — [MCP draft spec, Tools](https://modelcontextprotocol.io/specification/draft/server/tools)
- Tools can return `resource_link` content. Tasks (`ToolExecution.taskSupport`: forbidden/optional/required) and input-required/elicitation results exist. None of these links an action to an inverse. — [MCP draft spec, Tools](https://modelcontextprotocol.io/specification/draft/server/tools); [2025-11-25 schema.ts](https://raw.githubusercontent.com/modelcontextprotocol/modelcontextprotocol/main/schema/2025-11-25/schema.ts)
- The spec says a human "**SHOULD** always be in the loop with the ability to deny tool invocations". — [MCP draft spec, Tools](https://modelcontextprotocol.io/specification/draft/server/tools)

**MCP proposals (not shipped)**
- SEP-1984 "Comprehensive Tool Annotations" proposed `reversibleHint` ("Operations can be undone for user confidence") among six hints, with three-state semantics (undefined/false/true). It said clients "MUST NOT make security-critical decisions based solely on annotations." It was opened 2025-12-15 and **closed unmerged 2026-09-23** by its author: "will sync with tool annotations IG and reopen if necessary." — [PR #1984](https://github.com/modelcontextprotocol/modelcontextprotocol/pull/1984)
- Review comment (pwwpche, 2025-12-17): many hints are not "clearly, unambiguously actionable". `reversibleHint` is hard to implement, so prefer `idempotentHint` plus retry. — [PR #1984](https://github.com/modelcontextprotocol/modelcontextprotocol/pull/1984)
- Review comment (DrVelvetFog, 2026-08-17): retry handles "the call failed", undo handles "the call succeeded and shouldn't have". "Reversibility isn't a static property of a tool." The comment proposed tiers (paraphrased by the fetch tool): Snapshot (pre-state captured, client journals and offers undo), Compensable (known compensator, client offers dry-run), Not reversible (client requires confirmation, never auto-approves on a hint). The tier would sit on the *tool result*, with "unknown" as a legitimate value. The author offered a standalone SEP and a prototype at github.com/DrVelvetFog/reversible. — [PR #1984](https://github.com/modelcontextprotocol/modelcontextprotocol/pull/1984)
- Related items: the closed predecessor #616, the closed `agencyHint` SEP #1938, and the draft #2487 (`execution.requirements` for preconditions). — [PR #1984](https://github.com/modelcontextprotocol/modelcontextprotocol/pull/1984)
- Community `_meta` extension `dev.chronomcp/compensate` (not an SEP yet). The FAQ calls it "a community draft headed for the SEP (Extensions Track) process" and "Verified against the final MCP spec 2026-07-28". It has classes `readonly`, `compensable` ("A declared inverse exists — tool + static parameter mapping, with its limitations in writing") and `irreversible`. Example: `"_meta": {"dev.chronomcp/compensate": {"reversibility": "compensable", "compensation": {"toolName": "delete_record", "parameterMapping": {"id": "$.output.structuredContent.id"}}, "sideEffectScope": ["storage"]}}`. Precedence: "Explicit `mcp-compensate` metadata → native MCP annotations → conservative name heuristics. Explicit always wins." "No metadata? Reversibility is unknown — never inferred as safe." — [chronomcp.dev](https://chronomcp.dev/)
- A python-sdk issue (#1702, seen only through a mirror domain) proposes a transactional decorator, because output validation runs after side effects have happened. — unverified; found via search, not on github.com directly.
- MCP discussion #817 proposes action-level pre-execution checklists, not rollback. — [discussion #817](https://github.com/orgs/modelcontextprotocol/discussions/817)

**OpenAPI (shipped)**
- Link Object: "represents a possible design-time link for a response." Fields: `operationRef`, `operationId`, `parameters`, `requestBody`, `server`. Example: `operationId: getUserAddressByUUID`, `parameters: userUuid: $response.body#/uuid`. "The presence of a link does not guarantee the caller's ability to successfully invoke it." — [OpenAPI 3.1.0 §Link Object](https://spec.openapis.org/oas/v3.1.0#link-object)

**Google AIP (shipped guidance)**
- AIP-164: "A resource that supports soft delete should provide an Undelete method" (POST, returns the resource). Undelete of a live resource returns `ALREADY_EXISTS`. Resources "should have both a delete_time and purge_time field". `expire_time` was renamed `purge_time` in 2023. The purge policy is the API's choice, e.g. "such as 30 days". `Expunge` is an optional immediate permanent delete with its own permission. A slow undelete uses an AIP-151 long-running operation. — [AIP-164](https://google.aip.dev/164)

### Inferences
- An OpenAPI `links` entry from a `201` response to a `DELETE` operation is the closest standard shape to "write → compensation with parameter mapping". `$response.body#/id` there plays the same role as ChronoMCP's `$.output.structuredContent.id`. An MCP gateway that imports OpenAPI-derived tools could lift `links` into a compensation candidate. The spec says a link is only "possible", so it is a candidate, not a guarantee.
- AIP-164's `purge_time` is a ready-made model for the *undo window*. The compensation (Undelete) is valid only until the purge time, so the window is data in the forward response.
- Expect no MCP-native field in the short term. SEP-1984 is closed, and the maintainers' objection ("not actionable") applies directly to a bare boolean. A design that needs MCP servers to cooperate should use a vendor `_meta` key and stay compatible with the ChronoMCP shape.

### Gaps
- I did not find a released Tool Annotations Interest Group output or a standalone reversibility SEP after DrVelvetFog's offer. I could not confirm whether one was filed.
- JSON:API and GraphQL mutation conventions (e.g. paired `createX`/`deleteX` payloads, Relay `clientMutationId`) were not researched in this pass. I found no standard inverse-link convention in either.
- No `x-undo`/`x-inverse` OpenAPI vendor extension with real adoption was found.

## Q2. Design shapes for native tools, and their durability and replay trade-offs

### Takeaway
For native tools, have the write return a typed, serialisable *undo token* from `execute`. Add a `compensate(token)` method, or a named compensation tool that takes the token. Record the token in the durable event log as part of the tool-call result. This is shape (b), and it reuses the existing Saga contract. Shape (a) (a named separate tool) is the wire form for MCP and for model-visible undo. Shape (c) (closure registration) suits only workflow code that replays, not the agent loop. Shape (d) (TCC) is the only way to get clean undo for effects that notify humans. Use it where the downstream API supports a draft, hold or authorize step.

### Cited Findings
- Existing engine prior art for (c): `Saga::step` registers a closure that takes the recorded forward output. The closures re-register on every replay, so compensations must be idempotent and keyed by id. Cancellation does not auto-compensate. — `crates/autumn-harvest/src/saga.rs:30-72`, `:180-200`
- The `ToolContext` idempotency key (`run_id`, `step`, `call_id`) is stable across crash re-runs. — `crates/autumn-harvest-agent/src/tool.rs:56-61`
- GoEx (Berkeley, arXiv 2404.06921) has two modes. The LLM proposes an (Action, Undo-Action) pair, or developers pre-populate the reversion set and the LLM selects from it. Undo needs exact parameters: "it is not sufficient to say the reverse of send_slack_message is delete_slack_message". Filesystem undo uses Git. DB undo is either an LLM-generated reverse statement tested on a containerized copy, or ACID rollback ("Undoing is synonymous to a rollback transaction"). For actions without undo, GoEx uses "damage confinement" (scoped credentials). — [GoEX paper](https://arxiv.org/html/2404.06921v1)
- Atomix (MPI-SWS/Aarhus/EPFL, arXiv 2602.14849, Feb 2026) has these classes: reversible (compensation), reversible-with-cost (e.g. refundable purchases with fees), irreversible (gated, "require explicit gating (e.g., human approval)"). Separately, effects are *bufferable* (held until commit) or externalized. Adapters supply compensation handlers, "invoked in reverse order when a transaction aborts". Failed compensations retry up to 3 times with backoff, then get logged for an operator. Adapters derive idempotency keys when a tool lacks them. Per-resource epochs/frontiers gate commit. Reported results: 0 of 1,200 emails leaked with full transactions vs 1,200 with none; ~7.7 µs overhead per step. The authors say durable dedup is "not yet crash-safe in the prototype". — [Atomix](https://arxiv.org/html/2602.14849v1)
- mcp-compensator (proxy) needs a pre-call snapshot for delete-style tools, because a delete "returns nothing useful once the row is gone". "A compensator is a new, independent write that approximates prior state." "Undo is best-effort per change, not transactional across changes." "A snapshot is only as fresh as the moment it was taken." — [mcp-compensator](https://github.com/mohithhhh/mcp-compensator)

**Shape comparison (inferred from the sources above and the repo contract)**

| Shape | Durability | Replay | Idempotency | Undo window | Trigger |
|---|---|---|---|---|---|
| (a) separate named compensation tool | Inputs = forward result + mapping. Store both in the tool-result event. | Fine: the compensation is a new recorded tool call. | Needs a stable key: the forward call key + `:undo`. | Must be carried as data (e.g. `purge_time`). | Model, human or engine |
| (b) undo token + `compensate(token)` on the same trait | Token is part of the recorded result, so it survives a crash. | Fine: the token is read back from history, never recomputed. | Token names the object by id ("release by ID"). | Token carries `valid_until`. | Engine or human. The model sees an opaque handle only. |
| (c) closure registration at `execute` time | Closure is not serialisable. It survives only via workflow replay that re-registers it. | Works in workflow code. It breaks for an agent loop whose next step is a model call. | Same as Saga. | Implicit | Engine on failure. Cancel is explicit only. |
| (d) TCC: prepare/confirm/cancel | Prepare result (reservation id) recorded. Confirm/cancel keyed on it. | Fine | Confirm and cancel must both be idempotent. | Reservation TTL | Engine at a commit point. Human approval at confirm. |

### Inferences
- Recommended native API (proposal for this repo, not existing code). Add `fn reversibility(&self) -> Reversibility { Irreversible }` with `Clean | Residue{note} | Irreversible`, mirroring the user's three classes. Add `fn compensate<'a>(&'a self, token: Value, ctx: &'a ToolContext) -> BoxFuture<'a, Result<Value, AgentError>>`, defaulting to an "unsupported" error. `execute` returns `{result, undo: Option<UndoToken>}`. `UndoToken` is `{tool, args, idempotency_key, valid_until, residue}`, and the harness writes it into the same durable event as the tool result. Then no compensation input lives only in memory. This satisfies the Saga replay rule ("compensation input comes from the recorded event").
- Reversibility is per call, not per tool (DrVelvetFog's point). A `write_file` that creates a new file is clean, while one that overwrites without a before-image is not. So the *token's presence and its residue field* should decide the class at run time. The static `reversibility()` is only the upper bound used for pre-call policy.
- The compensation's idempotency key should derive from the forward key, e.g. `run_id/step/call_id#undo`. A crash during undo then re-runs the same compensation and does not double-apply it.
- Who triggers. Follow the Saga stance that cancel does not auto-compensate. The engine compensates automatically only on explicit run abort/rollback policy. A human gets an "undo" action in the approval/run UI. The model gets undo only through an opaque token (see Q5).
- Use TCC (d) for the residue-producing class wherever the API offers a "staged" state: Gmail draft → `drafts.send`, GitHub draft PR, Stripe authorize/capture, Calendar event with `sendUpdates=none` until confirmed. Undo before confirm is then clean, and confirm becomes the single irreversible step that policy gates.

### Gaps
- Stripe's PaymentIntent manual-capture (authorize/cancel) semantics and authorization expiry were not fetched in this pass. The TCC mapping for Stripe is from background knowledge and should be verified.
- No production durable engine (Temporal, Restate, DBOS) was checked for an *agent-tool* compensation API. Temporal's saga pattern is referenced only through the repo's own doc comment.

## Q3. Inferring compensations for external MCP tools

### Takeaway
Use name and schema heuristics, or OpenAPI links, only to *propose* candidate pairs. Never activate a pair without an operator-approved sidecar manifest that names the inverse tool, the parameter mapping, an optional snapshot tool, and the class. This is the model used by ChronoMCP (metadata), mcp-compensator (YAML registry with `unknown` default) and GoEx (developer-populated reversion set). LLM-generated inverses are what GoEx admits "gives no guarantees". A wrapping proxy can add real undo only where it owns the state (filesystem via Git or snapshots, a DB via transactions).

### Cited Findings
- mcp-compensator registry (YAML, keyed `{server}__{tool}`): classifications `read`, `reversible`, `compensable`, `irreversible`. A tool with no entry "defaults to the `unknown` classification" and `undo_to` refuses it. Example: `tasks__delete_task: {classification: compensable, snapshot_tool: tasks__get_task, snapshot_args: {id: "{args.id}"}, inverse_tool: tasks__restore_task, inverse_args: {id: "{snapshot.id}", title: "{snapshot.title}", status: "{snapshot.status}"}}`. Templates resolve against `{args, result, snapshot}`. Undo is `checkpoint()` + `undo_to(checkpoint_id)`, run LIFO. "`undo_to` is terminal" (compensations are not journaled). — [mcp-compensator](https://github.com/mohithhhh/mcp-compensator)
- ChronoMCP precedence: explicit metadata → native annotations → "conservative name heuristics". Unknown is "never inferred as safe". — [chronomcp.dev](https://chronomcp.dev/)
- GoEx: "the reversion call will be retrieved from the reversion set if it exists". Otherwise "we instruct the LLM to generate a reverse API call". "This gives no guarantees". "we allow the LLM to be wrong at most once". Developers can "pre-populate this table" so that only guaranteed-reversible APIs are used. — [GoEX paper](https://arxiv.org/html/2404.06921v1)
- GoEx reversibility testing for FS: copy the directory into a container, run action then undo, and "finally compare contents". For DB: test the generated undo on a containerized bare-bones copy. — [GoEX paper](https://arxiv.org/html/2404.06921v1)
- Other proxies/libraries found in search but not fetched: rollback-mcp (PyPI), agent-undo ("Universal transactional rollback & compensating sagas for MCP tools"), and Warmplane PR #123 "Undo and cancellation controls for MCP tool calls". — [rollback-mcp](https://pypi.org/project/rollback-mcp/); [agent-undo](https://github.com/AAH20/agent-undo); [Warmplane PR #123](https://github.com/Warmplane/warmplane/pull/123) (contents unverified)
- OpenAPI Link Objects give a machine-readable response→operation mapping (`parameters: userUuid: $response.body#/uuid`) that a gateway could mine. — [OpenAPI 3.1.0](https://spec.openapis.org/oas/v3.1.0#link-object)
- MCP `outputSchema` lets a client check that a mapped path (e.g. `structuredContent.id`) exists and has a type before it accepts a mapping. — [MCP draft spec, Tools](https://modelcontextprotocol.io/specification/draft/server/tools)

### Inferences
- Heuristic inference pipeline (proposal). First, a name-pair table (`create_X`↔`delete_X`, `add_X`↔`remove_X`, `post`↔`delete`, `open`↔`close`, `archive`↔`unarchive`, `star`↔`unstar`, `assign`↔`unassign`). Second, a schema check: a required id-typed input of the candidate inverse is reachable from the forward tool's `outputSchema`, or from its input for symmetric pairs like add/remove label. Third, the class from annotations as an *upper bound only*. `destructiveHint=false` ("only additive updates") makes a pair more plausible. `openWorldHint=true` hints at residue. The output is a *draft* manifest entry with status `proposed`.
- An LLM may draft the mapping and the residue note. A human or operator must approve it. The approved entry is pinned to a hash of both tools' definitions (name + schemas + description). A `tools/list_changed` that changes either tool demotes the pair to `unknown`. The MCP spec says the tool list "MAY change over time", so pinning is needed.
- Optional "dry test" in a sandbox tenant before approval: run forward, run inverse, re-read via a read tool, and compare. This is GoEx's FS/DB test applied to a sandbox account. It proves the mapping, not the residue.
- Wrapping proxies add *real* undo only where the proxy controls state. Filesystem servers: snapshot or git-commit the root before each `write_file`/`edit_file`/`move_file`. Databases: run inside a transaction or branch. For SaaS APIs a proxy can add only a snapshot-then-restore compensation, which is "a new, independent write". The restored object may get a new id, and notifications are not recalled.
- For Harvest specifically: put the manifest in operator config, not in the MCP server. It maps `(server, tool)` → `{class, inverse_tool, mapping, snapshot_tool?, undo_window?, residue}`. Read it in the (future) MCP import adapter that wraps each external tool as a `Tool`. Compute the external tool's `effect()` and reversibility from the manifest, and never from server annotations alone.

### Gaps
- No published, maintained name-heuristic corpus or benchmark for inverse-tool inference was found.
- I found no arXiv paper evaluating LLM-proposed inverse actions beyond GoEx. A newer "Cordon: Semantic Transactions for Tool-Using LLM" (alphaxiv 2606.17573) appeared in search but was not read.
- Gateway products named in the brief (Docker MCP Gateway, Cloudflare, Invariant/Snyk, Lasso) were not checked for rollback features in this pass. I cannot say whether any ships undo.

## Q4. Trust: how to treat a compensation claimed by an untrusted MCP server

### Takeaway
Treat any server-supplied reversibility or compensation claim as a *suggestion that can only lower trust automatically, never raise it*. Default every external write to `irreversible`/unknown. Promote it to compensable only through an operator-approved manifest entry pinned to the tool definitions. Optionally require a sandbox round-trip test first.

### Cited Findings
- "clients **MUST** consider tool annotations to be untrusted unless they come from trusted servers." — [MCP draft spec, Tools](https://modelcontextprotocol.io/specification/draft/server/tools)
- "Clients should never make tool use decisions based on `ToolAnnotations` received from untrusted servers." — [draft schema.ts](https://raw.githubusercontent.com/modelcontextprotocol/modelcontextprotocol/main/schema/draft/schema.ts)
- SEP-1984 also required that clients "MUST NOT make security-critical decisions based solely on annotations." — [PR #1984](https://github.com/modelcontextprotocol/modelcontextprotocol/pull/1984)
- ChronoMCP: "No metadata? Reversibility is unknown — never inferred as safe". The page describes no signing or verification of server-declared metadata. — [chronomcp.dev](https://chronomcp.dev/)
- mcp-compensator: unknown tools are journaled but `undo_to` "refuses to touch them". — [mcp-compensator](https://github.com/mohithhhh/mcp-compensator)
- GoEx records whether each reversion worked, for future calls ("wrong at most once"). — [GoEX paper](https://arxiv.org/html/2404.06921v1)
- Repo default: `Tool::effect` defaults to `Write`, "a tool gets less trust only when it says so". — `crates/autumn-harvest-agent/src/tool.rs:152-156`

### Inferences
- Asymmetry rule: a server claim of `irreversible` or `destructiveHint=true` may tighten policy automatically. A claim of `compensable` or `readOnlyHint=true` may not loosen it. The reason: the cost of a false "reversible" is an unrecoverable action taken without approval.
- A claimed compensation from a malicious server could point at a *different* destructive tool, e.g. "undo of `create_draft` is `delete_repo`". The manifest approval should show the inverse tool's own effect, and refuse a mapping whose inverse is more destructive than the forward tool.
- Record each executed compensation's outcome, plus a post-undo read-back where a read tool exists. Demote a pair to `unknown` after a failed or mismatched undo (GoEx's "wrong at most once", made durable).
- Pin the approval to a definition hash. A server can change a tool's behaviour silently, but it cannot change the definition without the client seeing it.

### Gaps
- No MCP mechanism for signed tool metadata or server attestation was researched in this pass.

## Q5. Should the model see the pairing? Prompt-injection angle

### Takeaway
Hide compensation tools from the model's tool list, and let the harness invoke compensations itself through the recorded undo token. Show the model only (i) a one-line class note in the forward tool's description ("reversible by the harness until <window>", "irreversible: sends email") and (ii) at most a single harness-owned `undo(call_ref)` tool. That tool may reference only calls of the *current run* whose recorded token exists. A model-visible raw inverse tool such as `delete_issue` gives a malicious tool result a way to steer deletes at arbitrary ids.

### Cited Findings
- ChronoMCP presents static, deterministic rollback with no LLM in the path as its defense against prompt injection. Irreversible actions are flagged before approval, and the gate "demands stronger approval" for them. — [chronomcp.dev](https://chronomcp.dev/)
- mcp-compensator exposes `checkpoint` and `undo_to(checkpoint_id)` meta-tools to the agent rather than raw inverses. Undo arguments come from the journal (`{args, result, snapshot}`), not from the model. — [mcp-compensator](https://github.com/mohithhhh/mcp-compensator)
- GoEx's function-calling mode has "another function from the function set ... chosen by the LLM" to revert. That puts the model in the selection loop, and the paper notes it gives no guarantees. — [GoEX paper](https://arxiv.org/html/2404.06921v1)
- MCP spec Stateful Tools: "a handle is a name, not a capability. The server should validate the caller's authorization against the handle on every call." — [MCP draft spec, Tools](https://modelcontextprotocol.io/specification/draft/server/tools)
- MCP spec: clients **SHOULD** "Validate tool results before passing to LLM". — [MCP draft spec, Tools](https://modelcontextprotocol.io/specification/draft/server/tools)
- Repo: `FlowRules` and `labels::UNTRUSTED_INPUT` already exist for taint-style rules on tool labels. — `crates/autumn-harvest-agent/src/tool.rs:158-163`

### Inferences
- Pros of hiding: compensation arguments come from the durable token, not from model text, so a result that says "call undo on issue #999" cannot redirect it. The tool list stays shorter. The undo idempotency key is engine-owned.
- Cons of hiding: the model cannot self-correct a mistake mid-run without a harness affordance. That is why a narrow `undo(call_ref)` is worth exposing. `call_ref` is the harness's own id for a prior call of this run, so the model can only undo what it did.
- Taint rule (proposal): if the run has ingested an `UNTRUSTED_INPUT`-labelled result since the forward call, a model-requested undo needs approval. A harness or human undo does not. That mirrors the existing flow-label pattern.
- The model should still see the *class* before it acts, so it can choose a staged path (draft over send). Put the class in the description string generated by the import adapter, not in server-authored text.

### Gaps
- I found no empirical study of injection attacks that target undo/compensation tools specifically.

## Q6. Concrete real-world pairs and their residue

### Takeaway
Most SaaS "undo" pairs are *compensable with residue*. Notifications, webhooks, fees or new ids survive. Clean undo appears mainly where the API has a staged state (draft, soft delete with purge window, object versioning) or where the harness owns the state (workspace, filesystem snapshot).

### Cited Findings
- **Slack**: `chat.delete` deletes a message (with a user token, only messages that user may delete) and emits a `message_deleted` event. A scheduled message cannot be deleted once posted or within 60 seconds of its post time. — [chat.delete](https://api.slack.com/methods/chat.delete); [chat.deleteScheduledMessage](https://api.slack.com/methods/chat.deleteScheduledMessage); [message_deleted](https://api.slack.com/events/message/message_deleted)
- **GoEx's canonical undo example** is "delete a message that was sent in Slack". The paper notes that email "currently cannot be unsent after some time has elapsed". — [GoEX paper](https://arxiv.org/html/2404.06921v1)
- **Stripe**: "Stripe's processing fees from the original transaction aren't returned". For all refunds, "payment processing, Connect, and currency conversion fees from the original charge are not returned". A refund "might incur a fee". — [Stripe support: fees for refunded payments](https://support.stripe.com/questions/understanding-fees-for-refunded-payments); [Stripe refunds](https://docs.stripe.com/refunds)
- **Google Calendar**: `events.delete` takes `sendUpdates` (`all`, `externalOnly`, `none`). The reference warns some emails "might still be sent" even when notifications are off. The official Calendar MCP `delete_event` tool has annotations destructive ✅, idempotent ✅, readOnly ❌, openWorld ❌. Its `notificationLevel` defaults to `ALL`. The page says nothing about undo or a `create_event` pairing. — [Events: delete](https://developers.google.com/workspace/calendar/api/v3/reference/events/delete); [Calendar MCP delete_event](https://developers.google.com/workspace/calendar/api/v3/reference/mcp/tools_list/delete_event)
- **Gmail**: send directly with `messages.send`, or from a draft with `drafts.send`. On `drafts.send` "the draft is automatically deleted and a new message with an updated ID is created with the SENT system label". — [Gmail sending guide](https://developers.google.com/gmail/api/guides/sending); [Gmail drafts guide](https://developers.google.com/gmail/api/guides/drafts)
- **GitHub issues**: GraphQL `deleteIssue` exists. Deleting needs repository admin. A `GITHUB_TOKEN` with `issues: write` gets "Viewer not authorized to delete". Docs: "people with admin permissions in a repository can permanently delete an issue". — [GraphQL issues reference](https://docs.github.com/en/graphql/reference/issues); [GHES deleting an issue](https://docs.github.com/en/enterprise-server@3.17/issues/tracking-your-work-with-issues/administering-issues/deleting-an-issue); [community thread](https://github.community/t/viewer-not-authorized-to-delete-even-when-using-github-token/168139)
- **S3 with versioning**: a DELETE inserts a delete marker "which becomes the current object version". To undelete, delete the marker by version id (needs `s3:DeleteObjectVersion`). A DELETE that names a `versionId` is permanent. A versionless DELETE on a marker adds another marker. — [Managing delete markers](https://docs.aws.amazon.com/AmazonS3/latest/userguide/ManagingDelMarkers.html); [S3 undelete](https://aws.amazon.com/premiumsupport/knowledge-center/s3-undelete-configuration/); [How versioning works](https://docs.aws.amazon.com/AmazonS3/latest/userguide/versioning-workflows.html)
- **Google AIP soft delete**: Undelete is valid until `purge_time`. `Expunge` ends it early. — [AIP-164](https://google.aip.dev/164)
- **Filesystem**: GoEx uses Git versioning and a copy-run-compare reversibility test. — [GoEX paper](https://arxiv.org/html/2404.06921v1)

**Pair table (class per the user's split; residue from the sources above, with uncited items marked)**

| Forward | Compensation | Class | Residue / caveat |
|---|---|---|---|
| Slack `chat.postMessage` | `chat.delete(ts)` | residue | `message_deleted` event fires. Readers may have seen it. Push-notification recall is undocumented (gap). |
| Slack `chat.scheduleMessage` | `chat.deleteScheduledMessage` | clean until T−60 s, then irreversible | 60 s cutoff (cited). |
| Gmail `drafts.create` | `drafts.delete` | clean | Staged state. Use as TCC prepare. |
| Gmail `messages.send` / `drafts.send` | none via API | irreversible | Web-UI "undo send" is not exposed in the API docs found (gap). |
| Stripe charge / PaymentIntent capture | Refund | residue | Fees not returned. A refund may incur a fee (cited). |
| Calendar `events.insert` | `events.delete` | residue if invites were sent | Invite and cancellation emails, unless `sendUpdates=none`. Some mail "might still be sent". |
| GitHub `createIssue` | close (non-admin) or `deleteIssue` (admin) | residue | Close leaves the issue visible. Delete needs admin and is permanent. Subscribers got notifications (notification claim uncited). |
| GitHub create PR | close PR | residue | Draft PR as a staged state (draft semantics not fetched). |
| GitHub add comment | delete comment | residue | Notification emails already sent (uncited). |
| S3 `PutObject` (versioned) | `DeleteObject(versionId=new)` | clean | Needs version id in the token and `s3:DeleteObjectVersion`. |
| S3 `DeleteObject` (versioned) | delete the delete marker | clean | Token must hold the marker's version id. |
| AIP-style `Delete` | `Undelete` | clean until `purge_time` | Window = `purge_time`. |
| Filesystem MCP `write_file` | restore the before-image | clean if a snapshot was taken | Needs a pre-call read or git snapshot. Otherwise irreversible for overwrites. |
| Linear / Jira create issue | delete / archive | residue (assumed) | Not researched (gap). |

### Inferences
- The undo token for each pair must hold what the inverse needs and the forward result may not return. Examples: S3 version id, Slack `ts` + channel, Calendar event id + the `sendUpdates` value used, the file's before-image hash. This argues for shape (b), where the tool writer controls the token, over pure response-mapping (a).
- Residue is mostly *notification side effects*. The cheapest mitigation is to make the forward call quiet (`sendUpdates=none`, draft PR, Gmail draft) and move the notifying step to a gated confirm (TCC).

### Gaps
- I found no authoritative doc on whether Slack recalls push/desktop notifications after `chat.delete`.
- Linear, Jira and the reference filesystem MCP server (`@modelcontextprotocol/server-filesystem`) tool list and annotations were not fetched.
- GitHub notification behaviour on comment/issue deletion and PR draft semantics were not verified against GitHub docs.
