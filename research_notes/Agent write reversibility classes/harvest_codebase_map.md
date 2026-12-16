# Harvest codebase map: where a reversibility classification of agent tool writes plugs in

Scope: a read-only study of `/home/user/autumn-harvest` at `c1cc01f` (trunk-dev head, 2026-12-07). Sources are repo paths with line numbers. Nothing was edited.

## 1. `ToolEffect` today: definition, every consumer, wire names, and what breaks if it grows

### Takeaway
`ToolEffect` is a four-variant, `Ord`-derived, snake_case serde enum. It is consumed in about 15 source files through three mechanisms: (a) ordinal comparisons (`>= Write`); (b) explicit per-variant rule lists; (c) recorded wire strings in workflow inputs, activity inputs, flow labels and policy blobs. The ordinal and exhaustive-`match` sites fail safe or fail to compile when a variant is added. The **explicit rule lists silently let a new variant through**: `ToolRules::read_only`, `ToolRules::ask_before_acting` and `FlowRules::rule_of_two`. Every recorded `ToolEffect` string is decoded by strict serde, so a new wire name cannot be read by an older worker. Rolling forward is the only safe order.

### Cited Findings
**Definition** — [tool.rs:17-55](crates/autumn-harvest-agent/src/tool.rs)
- The enum is `ReadOnly` ("Reads data. Changes nothing."), `Internal` ("Changes only the agent's own private state."), `Write` ("Changes data that other people can see.") and `External` ("Acts outside the app: mail, a third-party API, money."). — [tool.rs:23-32](crates/autumn-harvest-agent/src/tool.rs)
- It derives `PartialOrd, Ord, Hash, Serialize, Deserialize` with `#[serde(rename_all = "snake_case")]`. The doc reads: "`effect <= ToolEffect::Internal` reads as 'safe for an unattended run'." — [tool.rs:19-22](crates/autumn-harvest-agent/src/tool.rs)
- `ALL: [Self; 4]` and `as_str()` give the wire names `read_only | internal | write | external`. `Display` uses `as_str`. — [tool.rs:34-55](crates/autumn-harvest-agent/src/tool.rs)
- The trait default is `fn effect(&self) -> ToolEffect { ToolEffect::Write }`, with the note "a tool gets less trust only when it says so". The default is `Write`, not `External`. — [tool.rs:152-156](crates/autumn-harvest-agent/src/tool.rs)
- `FnTool` also defaults to `ToolEffect::Write` (lines 236 and 260). The builder `.effect(...)` sets it (lines 268-274). — [tool.rs:222-274](crates/autumn-harvest-agent/src/tool.rs)
- The model sees `ToolDefinition { name, description, input_schema }` only. The effect is never sent to the model. — [tool.rs:181-187](crates/autumn-harvest-agent/src/tool.rs)
- A test pins the order `ReadOnly < Internal < Write < External`. It also pins `serde_json::to_value(effect) == as_str()`. — [tool.rs:367-376](crates/autumn-harvest-agent/src/tool.rs)

**Policy: `ToolRules`** — [policy.rs](crates/autumn-harvest-agent/src/policy.rs)
- `Rule` is `Allow | Ask | Deny(String)`. `ToolRules` holds `by_name`, `by_effect: HashMap<ToolEffect, Rule>` and `unknown`. Lookup order is name, then effect, then **Allow**. — [policy.rs:79-99](crates/autumn-harvest-agent/src/policy.rs), [policy.rs:162-180](crates/autumn-harvest-agent/src/policy.rs)
- `read_only()` denies `Write` and `External` **by name of variant** and denies unknown tools. — [policy.rs:107-117](crates/autumn-harvest-agent/src/policy.rs)
- `only_effects(allowed)` iterates `ToolEffect::ALL` and denies each effect not in `allowed`, plus unknown tools (issue #2439). — [policy.rs:119-131](crates/autumn-harvest-agent/src/policy.rs)
- `ask_before_acting()` sets `Rule::Ask` on `Write` and `External` by name of variant. — [policy.rs:133-139](crates/autumn-harvest-agent/src/policy.rs)
- `effect_refusal(effect)` gives "this run may not run a tool of effect {effect}". This is a user-visible string that embeds the wire name. — [policy.rs:193-196](crates/autumn-harvest-agent/src/policy.rs)
- `Strictest` combines policies. A Deny wins, then RequireApproval, then Allow. — [policy.rs:198-200](crates/autumn-harvest-agent/src/policy.rs)

**Flow labels (Rule of Two)** — [flow.rs](crates/autumn-harvest-agent/src/flow.rs)
- Each call carries `effect_label(tool.effect())`: `"effect:read_only" | "effect:internal" | "effect:write" | "effect:external"`. This is an exhaustive `match`. — [flow.rs:40-60](crates/autumn-harvest-agent/src/flow.rs)
- "A run tree records the labels of every call that the decision lets run… Replay reads the recorded decision and does not check the rules again." — [flow.rs:1-16](crates/autumn-harvest-agent/src/flow.rs)
- `FlowRules::rule_of_two()` asks when `{untrusted_input, private_data, effect:write}` or `{…, effect:external}` complete. The two sets are listed by variant. — [flow.rs:171-189](crates/autumn-harvest-agent/src/flow.rs)
- The recorded labels are stored as strings in `ModelTurnRequest.flow_labels` / `flow_released`. — [types.rs:745-752](crates/autumn-harvest-agent/src/types.rs)
- The recorded labels are also stored in `ToolCallRequest.labels` ("The tool-call activity refuses a tool whose labels grew after the decision"). — [types.rs:916-920](crates/autumn-harvest-agent/src/types.rs)
- The activity enforces it: `if !call_labels(Some(tool)).is_subset(recorded)` returns "the tool labels changed after the decision; call the tool again". — [harness.rs:1649-1655](crates/autumn-harvest-agent/src/harness.rs)

**Harness decision + second check in the activity** — [harness.rs](crates/autumn-harvest-agent/src/harness.rs)
- The decision phase layers `ToolRules::only_effects(allowed_effects)` and `ToolRules::read_only()` under `Strictest` on top of the app policy. — [harness.rs:1331-1365](crates/autumn-harvest-agent/src/harness.rs)
- `tool_call_with` re-checks the decision in the activity in this order: mandate, then unknown tool, then the probe effects (`ToolOutcome::probe_refused`), then **`if request.read_only && tool.effect() >= ToolEffect::Write`**, then `allowed_effects`, then labels. — [harness.rs:1600-1655](crates/autumn-harvest-agent/src/harness.rs)
- The comment explains why: "The decision and the call can run on workers with different tool lists, for example in a deploy." — [harness.rs:1638-1642](crates/autumn-harvest-agent/src/harness.rs)
- Built-in tools have hard-coded effects. One built-in at harness.rs:2193-2213 is `Internal` ("The policy sees it as a known tool with the `Internal` effect"). — [harness.rs:2193-2213](crates/autumn-harvest-agent/src/harness.rs)

**Recorded task / activity shapes** — [types.rs](crates/autumn-harvest-agent/src/types.rs)
- `Probe` is a one-byte bitmask in memory ("so `AgentTask` does not grow… close to the `large_futures` threshold"). Its bits are `ReadOnly=1, Internal=2, Write=4, External=8` (exhaustive match). The wire shape is `{"effects": [...]}` through `ProbeWire`, which is `#[serde(deny_unknown_fields)]` ("an old worker never drops a part of the mark"). — [types.rs:45-118](crates/autumn-harvest-agent/src/types.rs)
- `AgentTask.read_only: bool` ("Refuse every tool call that writes or acts outside the app"), with `#[serde(default)]`. — [types.rs:176-178](crates/autumn-harvest-agent/src/types.rs)
- `AgentTask.allowed_effects: Option<BTreeSet<ToolEffect>>` (issue #2439, "It only narrows the run"). — [types.rs:287-292](crates/autumn-harvest-agent/src/types.rs)
- `ModelTurnRequest` holds `read_only`, `allowed_effects` and `flow_labels`. — [types.rs:700-792](crates/autumn-harvest-agent/src/types.rs)
- `ToolCallRequest` holds `read_only`, `labels`, `allowed_effects` and `probe_effects`. — [types.rs:895-950](crates/autumn-harvest-agent/src/types.rs)
- `ToolOutcome::probe_refused(effect)` writes `{"error":"probe_effect_refused","effect":"<wire>"}` into the recorded result content. — [types.rs:1012-1025](crates/autumn-harvest-agent/src/types.rs)
- `ToolOutcome` = `{content, is_error, workspace?, authorization?}`. It has no effect or compensation field today. — [types.rs:966-982](crates/autumn-harvest-agent/src/types.rs)
- The workflow copies `task.allowed_effects` and `task.probe` into each request at workflow.rs:594, 2397-2398 and 3762-3769. — [workflow.rs:594](crates/autumn-harvest-agent/src/workflow.rs), [workflow.rs:2397](crates/autumn-harvest-agent/src/workflow.rs)

**Speculative draws (strategies)** — [sampling/draws.rs](crates/autumn-harvest-agent/src/sampling/draws.rs), [sampling/policy.rs](crates/autumn-harvest-agent/src/sampling/policy.rs)
- `SamplingPolicy.draw_effects: BTreeSet<ToolEffect>` defaults to `[read_only]`. — [sampling/policy.rs:176-200](crates/autumn-harvest-agent/src/sampling/policy.rs)
- `draw_task` sets `allowed_effects = task ∩ draw_effects` and `read_only = task.read_only || !(contains Write || contains External)`. The reason: "A worker that predates `allowed_effects` then still refuses a write". It keeps `context_reset` only if `Internal` is allowed. It sets no delivery, no memory and no workspace "so N draws never make N writes to one store". — [sampling/draws.rs:262-295](crates/autumn-harvest-agent/src/sampling/draws.rs)
- The module doc says "Each draw runs with `allowed_effects` set to the draw effects of the policy, met with the effects of the profile. So a draw never gets more than a single run." — [sampling/draws.rs:13-16](crates/autumn-harvest-agent/src/sampling/draws.rs)
- Rationale in the design: "A draw writes N times. | Each draw gets `draw_effects` meet the effects of its task." "An older worker drops `allowed_effects`. | A draw with no write effect is also read-only." — [DESIGN-2439.md:44-49](docs/design/DESIGN-2439.md)
- ADR 0017: draws run `ReadOnly` tools only by default. "A strategy that writes needs an operator to widen `draw_effects`." — [0017-inference-strategies.md:33](docs/adr/0017-inference-strategies.md), [0017:49](docs/adr/0017-inference-strategies.md)
- Draws and probes are refused delegation to a durable peer. "A mandate cannot carry an effect set, so a narrowed run never asks one (issue #2439)". — [workflow.rs:3338-3343](crates/autumn-harvest-agent/src/workflow.rs)
- A `sweep` child copies `read_only` and `allowed_effects` from the parent. — [workflow.rs:2910-2918](crates/autumn-harvest-agent/src/workflow.rs)

**Live probes (refine)** — [eval/probe.rs](crates/autumn-harvest-agent/src/eval/probe.rs), [refine/policy.rs](crates/autumn-harvest-agent/src/refine/policy.rs)
- `LiveProbe.effects: BTreeSet<ToolEffect>`. `probe_task` sets `task.probe = Some(Probe::new(effects))`. — [eval/probe.rs:167-168](crates/autumn-harvest-agent/src/eval/probe.rs), [eval/probe.rs:340-346](crates/autumn-harvest-agent/src/eval/probe.rs)
- Wire test: `json!({"effects": effects})`. An unknown key (`"source"`) fails. — [eval/probe.rs:744-772](crates/autumn-harvest-agent/src/eval/probe.rs)
- `RefinePolicy` is `#[serde(deny_unknown_fields)]`. `probe_effects` defaults to `[read_only]`. `POLICY_KEYS` includes `"probe_effects"`. — [refine/policy.rs:57-65](crates/autumn-harvest-agent/src/refine/policy.rs), [refine/policy.rs:653-690](crates/autumn-harvest-agent/src/refine/policy.rs)
- `every_effect()` contains an exhaustive `match` "so a new variant fail[s] to compile here, so `RefinePolicy::probe_rules` never lets a new effect through". This is a compile-time tripwire. — [refine/policy.rs:635-647](crates/autumn-harvest-agent/src/refine/policy.rs)
- `probe_rules()` denies each non-listed effect and unknown tools. — [refine/policy.rs:711-737](crates/autumn-harvest-agent/src/refine/policy.rs)
- Storage: `harvest_agent_refine_policies(kind, seq, old_body BYTEA, new_body BYTEA, actor_kind CHECK='operator', …)`. It is append-only by trigger. The policy body is an encoded blob, not a column per effect. — [migrations/20261103134706_harvest_agent_refine_policies/up.sql](crates/autumn-harvest/migrations/20261103134706_harvest_agent_refine_policies/up.sql)
- The CLI parses `--probe-effects read_only,internal` and `--draw-effects`. — [cli/agent_profile.rs:158, 425-426](crates/autumn-harvest-cli/src/agent_profile.rs), [cli/agents.rs:207, 323](crates/autumn-harvest-cli/src/agents.rs)
- The docs table says `probe_effects` is "Any subset of `read_only`, `internal`, `write`, `external`". — [agent-adapter.md:2922](docs/agent-adapter.md)

**Overlay / read_only floor** — [agent/overlay.rs](crates/autumn-harvest-agent/src/agent/overlay.rs)
- `Ceilings.allow_clear_read_only` defaults to false. `OverlayError::ClearsReadOnly` is raised when an overlay clears a profile's `read_only`. — [overlay.rs:99-117](crates/autumn-harvest-agent/src/agent/overlay.rs), [overlay.rs:174-176](crates/autumn-harvest-agent/src/agent/overlay.rs), [overlay.rs:319-325](crates/autumn-harvest-agent/src/agent/overlay.rs)
- ADR 0016: "One floor is fixed: an overlay never clears `read_only`." — [0016-agent-refinement.md:26](docs/adr/0016-agent-refinement.md)

**Tools that pick an effect**
- `SandboxTool::effect()` reads runtime config. `NetworkPolicy::Allow` gives `External`. `Deny` with isolation `>= MicroVm` gives `Internal`. `Deny` in a host process gives `Write` ("Code in a host process can change host files"). — [sandbox.rs:217-228](crates/autumn-harvest-agent/src/sandbox.rs)
- `SkillTool` is `ReadOnly`. — [skill.rs:174-195](crates/autumn-harvest-agent/src/skill.rs)
- Swarm tools: `Board` is `ReadOnly`. `Post|Claim|Renew|Release|Submit` are `Write`. — [swarm/tools.rs:439-446](crates/autumn-harvest-agent/src/swarm/tools.rs)
- The memory tool is `Internal` "so a read-only run may still use it". — [memory.rs:969-970, 1049-1051](crates/autumn-harvest-agent/src/memory.rs)
- The docs state the unattended rule: "The policy denies a tool with the `Write` or `External` effect… The tool-call activity checks the effect again before it runs a tool." — [agent-adapter.md:965-978](docs/agent-adapter.md)

**`approval.rs`** contains no `ToolEffect` reference. It defines the `Approval` signal payload (`Approve | Edit{arguments} | Reject`) and per-wait signal names. — [approval.rs:1-60](crates/autumn-harvest-agent/src/approval.rs)

### Inferences
- **Silent-widening hazard.** Suppose new variants are added *above* `Write` (e.g. `WriteCompensable < WriteResidue < Write/Irreversible < External`), or a second field is used. Then `ToolRules::read_only()` and `ask_before_acting()` would map the new variants to `Allow`, because by-effect lookup falls through to Allow ([policy.rs:162-172](crates/autumn-harvest-agent/src/policy.rs)). `FlowRules::rule_of_two()` would also not fire, because it lists `effect:write` and `effect:external` only. In a read-only run the activity's `>= Write` ordinal check would still refuse such calls. `ask_before_acting` and Rule of Two have no ordinal backstop. These three constructors must be rewritten as ordinal or `ALL`-filtered rules.
- **Compile-time tripwires.** Adding a variant breaks the build at these sites, which is the desired behaviour: `as_str` ([tool.rs:40-47](crates/autumn-harvest-agent/src/tool.rs)), `effect_label` ([flow.rs:42-49](crates/autumn-harvest-agent/src/flow.rs)), `Probe::bit` ([types.rs:87-95](crates/autumn-harvest-agent/src/types.rs)), `every_effect` ([refine/policy.rs:637-647](crates/autumn-harvest-agent/src/refine/policy.rs)), and `ALL: [Self; 4]`, a fixed-length array.
- **Bitmask capacity.** The `Probe` mask is `u8` with 4 bits used, so up to 8 variants fit without growing `AgentTask`.
- **`draw_task`'s `writes` test.** It checks `Write || External` by name ([sampling/draws.rs:284-285](crates/autumn-harvest-agent/src/sampling/draws.rs)). A new write variant would then be marked `read_only = true`, so a draw allowed `write_compensable` could never run it. This fails closed but is wrong. Replace it with an ordinal or a predicate.
- **Replay / upgrade compatibility.** `ToolEffect` strings are recorded in these places:
  - `AgentTask` (workflow input): `allowed_effects` and `probe`.
  - `ModelTurnRequest` / `ToolCallRequest` (activity inputs): `allowed_effects`, `probe_effects` and flow label strings.
  - `ToolOutcome.content` of probe refusals.
  - Policy blobs: `harvest_agent_refine_policies`, which is append-only and so can never be rewritten, and the sampling policy store.

  serde rejects unknown enum strings, and `ProbeWire`/`RefinePolicy` add `deny_unknown_fields`. So an old worker that reads a new variant fails to decode. A new worker reads old histories fine, as long as the old four names keep their exact spelling. **Never rename `write` or `external`.** Add names and keep the old ones decoding.
- **Recorded flow labels.** Suppose a tool's declared effect changes (e.g. from `write` to a new `write:compensable` label) between the decision and the activity, as in a rolling deploy. The activity then refuses the in-flight call with "the tool labels changed after the decision" ([harness.rs:1649-1655](crates/autumn-harvest-agent/src/harness.rs)). This fails safe but is visible to users. A second field (e.g. `reversibility`) that does *not* change `effect_label` avoids that churn. Adding a separate label such as `reversibility:irreversible` would trigger the same subset check.
- **Default effect.** The default `Write` sits below `External`. An unlabelled custom tool is therefore *not* treated as irreversible today. A reversibility field should default to the most conservative class (irreversible / unknown), mirroring "a tool gets less trust only when it says so".
- **Behaviour changes need a patch.** Changing workflow-side branching on recorded data needs a `ctx.patched`-style gate, as `agent_read_only_memory_snapshot` does ([memory.rs:362](crates/autumn-harvest-agent/src/memory.rs), [agent-adapter.md:984-985](docs/agent-adapter.md)). Activity-side checks (harness) are not replayed, but they are recorded results.

### Gaps
- `sampling/store.rs` SQL shape was not opened beyond its header ("A set validates the policy, writes it and writes an audit row"). The exact column/blob encoding of `draw_effects` there is unverified ([sampling/store.rs:1-9](crates/autumn-harvest-agent/src/sampling/store.rs)).
- The SQLite counterparts (`crates/autumn-harvest-sqlite/src/overlay_log.rs` etc.) were not opened.
- Test files with heavy `ToolEffect` use would need updating. They are not individually audited: tests/mesh.rs (42 refs), eval.rs (25), sqlite_loop.rs (24), always_on.rs (18), live_probe_postgres.rs (16) and others.

## 2. MCP: plugin `ToolKind` and MCP annotation mapping

### Takeaway
Harvest **exports** MCP tools: the workflows it serves. It does **not import** MCP tools into the agent harness. The agent crate has no MCP client. Export annotations are minimal: `readOnlyHint` only. There is no `destructiveHint`, `idempotentHint` or `openWorldHint`. The docs record the absent `destructiveHint` as a known gap. They also name an autumn-web `#[agent_operable]` grant with `compensable` / `irreversible` values, which matches the proposed taxonomy by name.

### Cited Findings
- `ToolKind { Start, DagStart, Status, Signal, Update, Watch }`. `is_mutation()` is true for Start/DagStart/Signal/Update and gates read-only operators (issue #776). — [mcp_tools.rs:98-136](crates/autumn-harvest-plugin/src/mcp_tools.rs)
- "everything here runs at the HTTP edge. No `WorkflowEvent` variant, no migration, no replay surface". — [mcp_tools.rs:28-30](crates/autumn-harvest-plugin/src/mcp_tools.rs)
- The MCP Tasks JSON-RPC route emits `"annotations": {"readOnlyHint": false}` for every tool in `tools/list`. — [mcp_tasks.rs:1199-1212](crates/autumn-harvest-plugin/src/mcp_tasks.rs)
- Docs: "Read tools (`_status`) carry `readOnlyHint: true`; the mutating tools carry `readOnlyHint: false`. Known gap: the mutating workflow tools carry no literal `destructiveHint`. autumn-web (still as of 0.8) derives it from the HTTP verb unless a route carries an `#[agent_operable]` authority grant… `ApiDoc::agent_authority` stays `None`. A `compensable` or `irreversible` grant would emit the hint." — [mcp-tools.md:218-225](docs/mcp-tools.md)
- Tests assert `readOnlyHint` on the generated tools. — [mcp_tools_http_tests.rs:249-259](crates/autumn-harvest-plugin/tests/mcp_tools_http_tests.rs)
- A grep for `idempotentHint|openWorldHint|destructiveHint` in `crates/` finds no code hits. The only hits are docs prose. The agent `src/` has no MCP module (directory listing of `crates/autumn-harvest-agent/src`).

### Inferences
- A reversibility class on a `#[workflow(mcp)]` export could set `ApiDoc::agent_authority` to the autumn-web `compensable`/`irreversible` grant, which closes the documented `destructiveHint` gap. A saga-backed workflow would map to `compensable`.
- An inbound mapping (MCP annotations to `ToolEffect` + reversibility) has no current home, because the harness has no MCP tool adapter. A future MCP client tool would need a mapping table. The natural one is `readOnlyHint` → ReadOnly, `openWorldHint` → External, `destructiveHint=false` → compensable-ish. Annotations are hints from untrusted servers, so the mapping must only *narrow* trust.

### Gaps
- The autumn-web crate source (the `#[agent_operable]` grant enum and its exact values and semantics) is not in the local cargo registry, so it could not be verified. The only evidence is docs/mcp-tools.md:221-225.

## 3. Workflow-engine saga support and whether agent tool calls could use it

### Takeaway
`Saga` is an in-memory LIFO compensation stack bound to a `WorkflowContext`. Compensations are re-registered on every replay and must be idempotent activities. Cancellation does not auto-compensate. A failed compensation does not stop the rest, and the unwind raises `SagaCompensationFailed`. There is **no pivot or irreversible-step concept** in either the engine or the verifier. The agent crate **never uses `Saga`**. `agent_loop` is a workflow, so a compensation registry could sit in the workflow loop. It would need a new recorded "undo" payload, because the forward result `T` is today the `ToolOutcome`, which carries no undo data.

### Cited Findings
- "A `Saga` records compensating actions for successful forward steps. If a later step fails, the recorded actions run in reverse order before the original error is returned." — [saga.rs:1-8](crates/autumn-harvest/src/saga.rs)
- `Saga { ctx, compensations: Vec<Box<dyn FnOnce() -> BoxFuture<HarvestResult<()>>>> }`. It is in-memory only. — [saga.rs:17, 120-123](crates/autumn-harvest/src/saga.rs)
- `step(step, compensate)`: on success it pushes `compensate(output.clone())`. On failure it unwinds LIFO. "When any compensation fails, all remaining compensations are still attempted before returning `HarvestError::SagaCompensationFailed`." — [saga.rs:146-215](crates/autumn-harvest/src/saga.rs)
- `push_compensation` (crate-private, issue #780) registers without running a forward step. The DAG unwind uses it. — [saga.rs:217-238](crates/autumn-harvest/src/saga.rs)
- "Cancellation does not auto-compensate… The workflow author must check for cancellation and invoke `compensate_all` explicitly." — [saga.rs:30-48](crates/autumn-harvest/src/saga.rs)
- "Compensation closures are re-registered on every workflow replay… Compensation activities must therefore be idempotent." — [saga.rs:50-63](crates/autumn-harvest/src/saga.rs)
- Observability uses `saga_compensated:{seq}` / `saga_compensation_failed:{seq}` `MarkerRecorded` markers. They need "no new `WorkflowEvent` variant and no migration". Metrics are `harvest.saga.compensated` / `harvest.saga.compensation_failed` ("the alertable dangling-state signal"). — [saga.rs:74-93](crates/autumn-harvest/src/saga.rs)
- The verifier (issue #2010) reads manifest flow graphs. "can a completed forward step of a `Saga` reach an error exit with no unwind on the way?" `saga-step` ok edges set the flag, `saga-compensate` clears it, and an `err`/`unknown` exit with the flag set is a gap. Escapes, untracked results, two sagas and code-running boundaries give `unknown`. — [verify/saga.rs:1-25](crates/autumn-harvest-verify/src/saga.rs)
- A grep for `pivot|irreversib|compensable` finds only sandbox `pivot_root` and CLI prose. It finds no saga pivot concept (grep across `crates/` and `docs/`).
- A grep for `Saga|saga` in `crates/autumn-harvest-agent/src` finds no match.
- DESIGN-2012 (R&D spike) chooses per workflow between physical backout (savepoints), saga and hybrid escrow. Rule 1: "`effects_outside_database` gives `Saga`. A rollback cannot undo them." The Black hat note: "Rollback cannot undo an email or an HTTP call." — [DESIGN-2012.md:156-180](docs/design/DESIGN-2012.md), [DESIGN-2012.md:76-78](docs/design/DESIGN-2012.md)
- The forward result is a `ToolOutcome {content, is_error, workspace?, authorization?}`, which carries no compensation handle. — [types.rs:966-982](crates/autumn-harvest-agent/src/types.rs)

### Inferences
- Agent tool calls could register compensations in the `agent_loop` workflow: `Saga::new(ctx)` and `push_compensation` per successful compensable call. The compensation would be a new activity (e.g. `agent_tool_compensate`) that calls a `Tool::compensate(undo_token)` method. The undo token must be recorded in history (a new optional `ToolOutcome` field with `skip_serializing_if`, so old histories decode). Replay re-registers it.
- `push_compensation` is `pub(crate)` in the core crate. The agent crate would need it made public, or would use `step` with a no-op step.
- Saga's model is "all-or-nothing unwind on failure". An agent run has no single failure point. The trigger for undo is a person rejecting, a run being cancelled, or a refine/probe rollback. This is a policy decision outside Saga.
- Saga has no "pivot" (the last step after which no compensation happens). An irreversible tool call in an agent run is exactly a pivot. A design must decide whether compensable writes *before* an irreversible call stay undoable.
- The verifier cannot see the agent loop's dynamic tool calls. Its static check would not cover agent compensations.

### Gaps
- `docs/saga.md` was not read in full. The `harvest.saga.*` metrics' label sets were not checked.

## 4. Agent workspace: versioning and undo

### Takeaway
The workspace is the one place where a "clean undo" already exists by construction. Each successful tool call that changes it saves a content-addressed, encrypted snapshot. History records only the new `WorkspaceRef`, and only a recorded result moves the head. Retention deletes older snapshots of the same or older generation at the end of each op. So prior snapshots are restorable within an op, and they are gone after it unless retention changes. Read-only runs and probes never move the head.

### Cited Findings
- "It lives outside history, as snapshots in a `WorkspaceBlobs` store. This is the claim-check pattern: history records only the `WorkspaceRef` of each snapshot". Snapshots are content-addressed (SHA-256), keyed by generation and digest, encrypted by `PayloadCodecs`, and saved "Per call". — [workspace.rs:1-20](crates/autumn-harvest-agent/src/workspace.rs)
- "**Fenced.** A reference becomes the head only when history records the result that names it." — [workspace.rs:21-23](crates/autumn-harvest-agent/src/workspace.rs)
- "**Retention.** The end of each op that changed the head deletes every other snapshot of its generation or older, stale ones included." `retain(scope, keep)` deletes keys `!= head && generation <= keep.generation`. — [workspace.rs:24-32](crates/autumn-harvest-agent/src/workspace.rs), [workspace.rs:963-972](crates/autumn-harvest-agent/src/workspace.rs)
- `ToolContext.workspace` doc: "A change is saved after the call, when the call succeeds. A read-only run saves nothing, so a call that changes the workspace there returns an error (issue #2692)." — [tool.rs:76-80](crates/autumn-harvest-agent/src/tool.rs)
- In the activity: `keep_files = !request.read_only && request.probe_effects.is_none()`. On a read-only run with a changed workspace it returns `READ_ONLY_WORKSPACE_REFUSAL`. Otherwise it calls `save_workspace` and sets `outcome.workspace = head`. — [harness.rs:1661-1697](crates/autumn-harvest-agent/src/harness.rs)
- A call that asks for authorization "saves no workspace change… Its next run starts from the same head." — [harness.rs:1698-1702](crates/autumn-harvest-agent/src/harness.rs)
- `adopt_workspace` moves `progress.workspace.head` only from a recorded outcome. — [workflow.rs:2708-2716](crates/autumn-harvest-agent/src/workflow.rs)
- Before #2692, "an `Internal` tool could change the workspace on such a run and return success. The harness then dropped the change." — [shipped-work.md:39967](docs/shipped-work.md)
- The sandbox tool mounts the workspace (`uses_workspace() -> true`) and keeps outputs. Its effect is `Internal` with MicroVM + no network. — [sandbox.rs:205-228](crates/autumn-harvest-agent/src/sandbox.rs)

### Inferences
- A workspace-only tool is a natural "compensable, clean undo" class. The undo is "set head back to the previous recorded `WorkspaceRef`". It needs no tool cooperation, as long as the previous snapshot has not been retained away. Cross-op undo requires a retention change (keep N heads or keep the pre-op head). The TLA model `formal/tla/AgentWorkspaceRetention.tla` would need updating.
- Effects outside the workspace are not covered: a host-process sandbox with `Write`, or a network sandbox with `External`. The sandbox's effect is computed from config, so a reversibility class would also need computing: MicroVM+no-net gives workspace-only and clean undo; host process gives residue; network gives irreversible.
- Workspace semantics resemble "git-tracked file edit", but the snapshot is the whole tree, not a diff.

### Gaps
- `formal/tla/AgentWorkspaceRetention.tla` was not read.

## 5. External outbox, delivery, follow-ups, approvals, authorization: staging or delayed commit

### Takeaway
No mechanism executes an agent's irreversible tool action *later* with a cancel window. The closest analogs are: (a) the approval gate, which parks a call *before* execution on a durable signal with a timeout and a pre-notice; (b) the authorization wait, which parks and re-runs with the same idempotency key; (c) `agent_deliver`, a separate recorded activity for reports with at-least-once delivery deduped by key; (d) the engine's external outbox, a durable request→resolution relay for `ctx.signal/cancel/await_external`. The outbox is a transactional staging pattern (request committed in history, acted on by a scanner), but it is not exposed to agent tools.

### Cited Findings
- External outbox: "`ctx.signal()`, `ctx.cancel()` and `ctx.await_external()` record a request event. An outbox scanner… claims each request, acts on it and records a resolution event." The pending table is written by trigger "in the transaction that inserts the event". "The table is not `harvest_events`, so it is not an append-only exception." — [external_outbox.rs:1-20](crates/autumn-harvest/src/external_outbox.rs)
- The migrations are `20261119232545_harvest_external_outbox_pending` and `20261120004046_harvest_external_outbox_projection`. — (migrations dir listing, `crates/autumn-harvest/migrations/`)
- `delivery.rs`: the send is its own activity `agent_deliver`. "Its result is recorded, so a restart of the workflow does not send a report again… Delivery is therefore at least once. A `Delivery` that must not repeat a message dedupes on `Report::key`." Approval and authorization notices follow the same pattern. — [delivery.rs:1-25](crates/autumn-harvest-agent/src/delivery.rs)
- Approval gate: `gated_call` sends one notice, then "races the call's own approval signal against a durable deadline. A missing decision denies the call". — [workflow.rs:2168-2200](crates/autumn-harvest-agent/src/workflow.rs)
- Signal names are unique per wait, so a stale decision cannot release another call. `Approval::Edit` runs with edited arguments that "The policy does not check… again". — [approval.rs:1-40](crates/autumn-harvest-agent/src/approval.rs)
- Authorization (issue #2954): a tool returns `AgentError::authorization_required`. The loop parks on a durable signal. `Connected` "runs the same call again, with the same idempotency key". Verus proves "a call runs at most `MAX_AUTHORIZATION_WAITS` + 1 times". — [authorization.rs:1-27](crates/autumn-harvest-agent/src/authorization.rs)
- `can_wait = task.probe.is_none() && !task.unattended`. — [workflow.rs:2423](crates/autumn-harvest-agent/src/workflow.rs)
- Follow-ups: "A follow-up segment is therefore read-only unless `Followups::allow_actions` is set." — [followup.rs:11-12](crates/autumn-harvest-agent/src/followup.rs)
- ADR 0022: "A tool call can wait for the end user to connect an account". — [adr/README.md](docs/adr/README.md), [0022-end-user-authorization.md](docs/adr/0022-end-user-authorization.md)
- DESIGN-2724 holds the outbox pending-table design. DESIGN-2470 holds a "transactional outbox on a SQLite app". — [DESIGN-2724.md](docs/design/DESIGN-2724.md), [DESIGN-2470.md](docs/design/DESIGN-2470.md)

### Inferences
- An "undo window" for irreversible calls fits best as a variant of `gated_call`. Instead of waiting for approval, the call waits on a durable timer raced against a "cancel" signal. That is send-later with cancel, the Gmail "undo send" shape. Then the irreversible activity runs. The approval machinery already supplies unique signal names, notices, timeouts and replay safety.
- The delivery pattern ("separate recorded activity, at-least-once, dedupe on key") is the template the codebase already uses for an irreversible side effect, sending a message.

### Gaps
- DESIGN-2724, DESIGN-2470 and ADR 0022 bodies were only identified, not read in full.

## 6. Idempotency, retries, interrupts, caches, loop guard, context reset

### Takeaway
A tool call runs as an activity with `RetryPolicy::fixed(1, 0)`, so the engine adds no retries. Even so, "A call that was in flight at a crash runs again", and the tool must dedupe on `(run_id, step, call_id)`. Authorization re-runs keep the same key. Interrupts cancel only tools that opt in through `interruptible()`. The response cache, loop guard and context reset operate on model answers and recorded data. They do not re-execute tool calls by themselves. Forks and probes, however, can re-issue the same model-requested calls, and `probe_effects` exists to fence that.

### Cited Findings
- `ToolContext` doc: "`run_id`, `step` and `call_id` together are an idempotency key. A call that was in flight at a crash runs again, and the key lets the tool see that." — [tool.rs:56-64](crates/autumn-harvest-agent/src/tool.rs)
- `authorization_waits`: "The idempotency key stays the same." — [tool.rs:100-104](crates/autumn-harvest-agent/src/tool.rs)
- `#[activity(start_to_close = "10m", retry = RetryPolicy::fixed(1, Duration::ZERO))] agent_tool_call`. "It runs once… A retry would run a side effect twice for no gain." — [workflow.rs:3987-4010](crates/autumn-harvest-agent/src/workflow.rs)
- `interruptible()` defaults to false: "a side effect may be half done. Opt in only for a tool that is safe to stop at any point." — [tool.rs:165-170](crates/autumn-harvest-agent/src/tool.rs)
- `dispatch` races only opt-in tools against `INTERRUPT_SIGNAL`. — [workflow.rs:2461-2490](crates/autumn-harvest-agent/src/workflow.rs)
- Cancellation is forwarded to the tool, and "The run is never dropped." — [workflow.rs:4012-4025](crates/autumn-harvest-agent/src/workflow.rs)
- Response cache (issue #1998): it serves an identical model request from another run, "so a retry or a fork does not pay again". "Replay reads history and never reads the cache." — [response_cache.rs:1-14](crates/autumn-harvest-agent/src/response_cache.rs)
- Loop guard: it fingerprints tool name, arguments and result, and stops at `stop_after`. It runs "inside the workflow, on recorded data only". — [loop_guard.rs:1-12](crates/autumn-harvest-agent/src/loop_guard.rs)
- Context reset: `save_progress` is handled by the workflow with no activity, and "replay rebuilds the notes from history". — [context_reset.rs:1-25](crates/autumn-harvest-agent/src/context_reset.rs)

### Inferences
- "Compensable" requires the undo itself to be idempotent, as the Saga contract demands. The undo must also be keyed by the forward call's idempotency key.
- "Irreversible" tools must actually dedupe on the key, because the crash re-run exists despite `fixed(1)`. A reversibility design could require irreversible tools to declare key-honouring, or wrap them with a dedupe ledger.
- A cache-hit model answer in a fork leads to a new run that re-issues the same tool calls. Draws and probes default to `[read_only]` for exactly this reason. A reversibility class could let forks run compensable writes (with auto-undo at fork end) while still forbidding irreversible ones.
- `interruptible()` correlates with reversibility, since "safe to stop at any point" is a property of clean-undo tools. The two flags are distinct, though, and the design should not conflate them.

### Gaps
- Whether the engine re-dispatches an activity after a worker crash under `fixed(1)` (a heartbeat or start-to-close timeout re-dispatch) was not traced in the engine. The claim rests on the `ToolContext` doc text.

## 7. ADRs and design docs; where new records go

### Takeaway
Relevant decisions:
- ADR 0006: the agent adapter owns `Tool`/`ToolEffect`.
- ADR 0016: the `read_only` floor; probes default to read-only.
- ADR 0017: draws default to `ReadOnly`; writes need an operator.
- ADR 0022: authorization waits.
- DESIGN-2012: saga vs backout; outside-DB effects force saga.
- DESIGN-2439 / DESIGN-2378: effect sets and probes.
- DESIGN-2603: approval notices.
- DESIGN-2724: outbox.

A new design goes to `docs/design/DESIGN-<issue>.md` (or `DESIGN-<slug>.md`). An ADR goes to `docs/adr/0023-<slug>.md` plus a README index row, which a guard test checks. A changelog fragment goes to `docs/changelog.d/pr-<n>-<slug>.md`.

### Cited Findings
- ADR 0006 table: "`Tool`, `ToolEffect`, `FnTool` | … | Activity `agent_tool_call`". — [0006-agent-adapter-framework.md:32](docs/adr/0006-agent-adapter-framework.md)
- ADR 0016: "an overlay never clears `read_only`". "By default, `probe_effects` holds `read_only` only." — [0016-agent-refinement.md:26, 43](docs/adr/0016-agent-refinement.md)
- DESIGN-2378: "`ToolEffect` has four values. `RefinePolicy::probe_effects` defaults to `[read_only]`." "A live probe on production data is risky. The default must refuse each write." — [DESIGN-2378.md:78-83](docs/design/DESIGN-2378.md)
- DESIGN-2439: the type lives "the agent crate, next to `ToolEffect`". `AgentTask::allowed_effects` "only narrows". — [DESIGN-2439.md:19, 29](docs/design/DESIGN-2439.md)
- Other design records that touch the area: DESIGN-2603 (notice on park), DESIGN-sandbox-activities.md, DESIGN-2697/2715 (process sandbox FS), DESIGN-2005 (MCP Tasks), DESIGN-2373 (tool guidance: "The tool keeps its effect"). — [docs/design/](docs/design/README.md)
- Naming table: design record `docs/design/DESIGN-<issue>.md`; ADR `docs/adr/NNNN-<slug>.md`; plan `docs/plans/YYYY-MM-DD-<slug>.md`; R&D `docs/rnd/YYYY-MM-DD-<slug>.md`. "Never write one of these at the repository root" (`cargo xtask audit root-files`). — [design/README.md:8-21](docs/design/README.md)
- ADR index: "Name a new ADR `NNNN-<slug>.md`, with the next free number. Add one row to this index… The guard `crates/autumn-harvest-agent/tests/refine_docs.rs` fails when an ADR has no row". The last row is 0022, so the next is 0023. — [adr/README.md:1-8, last rows](docs/adr/README.md)
- Changelog: "Every substantive PR adds exactly one new file: `docs/changelog.d/pr-<number>-<slug>.md`", including "invariant/append-only notes (new `WorkflowEvent` variant? migration?)". "Do NOT edit… `docs/shipped-work.md`". — [changelog.d/README.md](docs/changelog.d/README.md)

### Inferences
- The git history is squashed to 50 commits, the earliest dated 2026-12-03. `git log -S ToolEffect` therefore returns only a retention refactor (`babba25`). The origin and rationale of the four rungs are not recoverable from git. The docs text is the only record.

### Gaps
- No ADR or design doc explains why the ladder has exactly four rungs, or why `Internal` and `External` were defined as they were. The only definition is the variant doc comments at [tool.rs:23-32](crates/autumn-harvest-agent/src/tool.rs). The ADR 0006 body was not read beyond line 32.

## 8. Project rules (CLAUDE.md) that constrain the design

### Takeaway
A reversibility feature that records undo tokens, or stages irreversible calls, must:
- add no new `harvest_events` rewriter, since only `erase` and `codec_rotation` are sanctioned;
- add any new table with ≤32 columns, a second-precision timestamped migration, `lock_timeout`, and Ledger profiles for each query;
- pass comment-hygiene (STE, ≤25-word sentences, no TODO without `#issue`);
- run automation through `cargo xtask` only;
- keep the old wire names decoding for replay;
- mirror every Postgres guard in SQLite.

### Cited Findings (all from /home/user/autumn-harvest/CLAUDE.md)
- `harvest_events` is append-only, with exactly two sanctioned `event_data` writers, PII erasure and codec rotation. "If you add another exception, it belongs in this list, with its own scope guarantee and its own proof." A new writer needs a new `EventRewrite` variant and a trigger migration. — [CLAUDE.md "Engine Invariants"](CLAUDE.md), [append_only.rs:33-58](crates/autumn-harvest/src/append_only.rs)
- Undo or compensation records must therefore be *new* events or rows. They must never rewrite a past `ToolOutcome`.
- Migrations: `YYYYMMDDHHMMSS_snake_case_name` from `date -u`. Set `SET LOCAL lock_timeout = '5s'` before locking a hot table. Build hot indexes with `CONCURRENTLY`. Read `docs/upgrading/online-migrations.md`. — [CLAUDE.md "Database Migrations"](CLAUDE.md)
- `diesel::table!` must have 32 columns or fewer (`cargo xtask audit diesel-table-width`). — [CLAUDE.md "Diesel Table Width"](CLAUDE.md)
- Each SQL-sending function needs a `docs/ledger/` profile (`cargo xtask audit ledger-profiles`, `--scaffold`). — [CLAUDE.md "Ledger Profiles"](CLAUDE.md)
- Append-only agent logs: refine policies (#2394), overlays (#2371) and swarm logs (#2814). A swarm post is a `Write` tool whose row can never change, so it is effectively irreversible. — [CLAUDE.md](CLAUDE.md), [swarm/tools.rs:439-446](crates/autumn-harvest-agent/src/swarm/tools.rs)
- Comment hygiene: STE style, ≤25 words per sentence (ratcheted), and no commented-out code, untracked TODO, contraction or review archaeology. — [CLAUDE.md "Comment Hygiene"](CLAUDE.md)
- No shell or Python scripts; use `cargo xtask`. — [CLAUDE.md "Repository Automation"](CLAUDE.md)
- Docs guards must not use live counts in prose ("`ToolEffect` has four values" in DESIGN-2378 is a frozen record, not a guard). — [CLAUDE.md "Keep docs guards from becoming conflict magnets"](CLAUDE.md)
- The SQLite backend mirrors guards. The refine policy, overlay and swarm stores "have the same guards". — [CLAUDE.md](CLAUDE.md)

### Inferences
- A "staged irreversible call" table or an "undo ledger" table needs a Postgres migration, a SQLite schema, Ledger profiles, and probably an append-only trigger by analogy with the other agent logs.
- An alternative with zero migration is to keep everything in history. That would mean a new optional `ToolOutcome.undo` field, plus `MarkerRecorded` names such as `tool_undo:{call}`, by analogy with `saga_compensated:{seq}`, which "need no new `WorkflowEvent` variant and no migration" ([saga.rs:84-91](crates/autumn-harvest/src/saga.rs)).

### Gaps
- `docs/ledger/README.md` and `docs/upgrading/online-migrations.md` were not read in detail.
