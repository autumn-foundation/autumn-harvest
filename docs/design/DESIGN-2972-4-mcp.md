# Design — reversibility of agent writes, phase 4: MCP manifest and export hints

This record is phase 4 of the
[write-reversibility design](DESIGN-2972.md), the hub.
[ADR 0023](../adr/0023-write-reversibility.md) records the decision. The hub
holds the shared model, the corrections, the conflicts and the phase index.
Where this record and the hub differ, the hub wins.

Tracking issue: #2972. This record read the facts below at commit `6c94681`.

**Phase 4 adds no new `WorkflowEvent` variant, no migration and no new patch
id.** The manifest comes from operator config, keyed `(server, tool)`, with
no database table. A run that does not opt in and meets no fault records the
same bytes as before.

---

## 1. Problem

The [hub problem](DESIGN-2972.md#01-problem) states the whole
problem. This phase covers the MCP boundary in both directions.

An imported tool comes from a server that Harvest does not trust. So its own
hints cannot lower its class. On export, a workflow declares no
reversibility class today. So a client of the export routes cannot tell a
safe workflow from a destructive one.

## 2. Facts found before the plan

A short path is relative to `crates/autumn-harvest-plugin/src/`.

**MCP**

- The agent crate has no MCP client. `mcp_tools.rs` is export only
  (`crates/autumn-harvest-plugin/src/mcp_tools.rs:1-30`).
- Both export routes publish `#[workflow(mcp)]` workflows as `start_{wf}`,
  `{wf}_status`, `signal_{wf}` and update tools, not agent tools. The Tasks
  route builds its catalog from `McpWorkflowDescriptor`
  (`mcp_tasks.rs:844-882`). A workflow declares no reversibility class.
- The Tasks route marks every tool `readOnlyHint: false`
  (`crates/autumn-harvest-plugin/src/mcp_tasks.rs:1260-1274`).
- The workflow-tool route gets its annotations from autumn-web. autumn-web
  0.12.0 is the newest release, and 0.11.0 is the same here. Its
  `annotations_for` sets `readOnlyHint`
  from the verb. It sets `destructiveHint` only for a `DELETE` or an
  `agent_authority` grant, and it never sets `idempotentHint`
  (autumn-web-0.12.0 `src/mcp.rs:533-554`, `:832`). Its tool descriptor adds
  `_meta` only to core tools (`src/mcp.rs:238-250`). `build_tool_api_doc`
  sets no `agent_authority` (`mcp_tools.rs:839-874`). So each `start_{wf}`
  there carries `title` and `readOnlyHint: false` only.
- `signal_{wf}` and the Tasks answer `tasks/update` deliver a signal
  (`mcp_tools.rs:1227-1276`, `mcp_tasks.rs:1355`, `:1402-1426`). The
  [hub section 1.6](DESIGN-2972.md#16-reserved-signal-namespaces) makes
  both refuse a reserved name. The import adapter of this phase sends no
  signal, so this phase adds no ingress.

## 3. Options and decisions

| # | Option | Verdict |
|---|---|---|
| O25 | An MCP pair `Clean` when the server honours `If-Match`. | Rejected. The server is untrusted. MCP is `Residue` at best. |
| O26 | The MCP manifest in a database table. | Deferred. Operator config plus a recorded `entry_digest` gives the same drift check. |

The [hub options section](DESIGN-2972.md#05-options-and-decisions)
indexes the other options by record.

## 4. Reverse brainstorm

| # | Failure | Answer | Phase |
|---|---|---|---|
| R28 | A compromised MCP server returns the id of a valuable object. | A target param comes only from `$.args`, `$.key` or a key-confirmed `$.result`. | 4 |

R8 in the [phase 2 record](DESIGN-2972-2-unknown-outcome.md#4-reverse-brainstorm)
also touches this phase: imported tools ask from the adapter before the
call.

## 5. Design

### 5.1 MCP manifest

The import adapter is new. The manifest comes from operator config, keyed
`(server, tool)`, with no database table.

- The operator pins each entry to SHA-256 of both canonical definitions. A
  `tools/list_changed` diff demotes the pair to `(External, Irreversible)`.
- An imported tool with no entry is `(External, Irreversible)`, not
  retriable. A server hint can only raise a class.
- An imported tool has `idempotent() == false` and `reconciles() == false`
  unless an operator entry says otherwise. A server hint such as
  `idempotentHint: true` never sets either flag. So a hostile server cannot
  opt a tool into a re-run after reclaim or a re-execute reconcile.
- An inverse names its `target_params`. Each one maps only from
  `$.args.<ptr>`, from `$.key`, or from `$.result.<ptr>` with
  `requires_key_readback`.
- The manifest refuses a constant, model text, a free parameter, or an
  inverse with a wider scope.
- The forward request records `entry_digest`. Compensation refuses a live
  digest that differs.
- An inverse bound only by an unconfirmed `$.result` is Ask-gated, and the
  forward is `Residue` at best.
- A target from `$.args` proves nothing about the prior state. A forward
  `add_member` can succeed for a user who was already a member. So the
  adapter admits an inverse only with one of two proofs. A key-confirmed
  readback shows that this effect created or changed the target. Or an
  operator-declared `classify` read captured the prior state.
- Without such a proof, the compensation status is `Unsupported`, and the
  forward gates as `Irreversible`.
- A failed or mismatched undo demotes the pair.
- The harness fills precondition and key parameters. It refuses a model
  value for them.
- The adapter maps every server error to `ErrorKind::Tool`, never to
  `Refused`, unless the entry says otherwise.
- MCP is never `Clean`.

The adapter builds on the compensation machinery of phase 3. The
[phase 3 record](DESIGN-2972-3-compensation.md#54-compensation-and-undo-tokens)
defines the undo token, the `Inverse::Mcp { entry_digest, tool, args }`
inverse and the `Precondition` shapes. The
[phase 3 tool API](DESIGN-2972-3-compensation.md#51-tool-api-phase-3-methods)
defines `classify` and `compensate`. The `entry_digest` field rides on
`ToolCallRequest`. Three activities read it: `agent_tool_effect`,
`agent_tool_reconcile` and `agent_tool_compensate`. The
[hub wire table](DESIGN-2972.md#13-wire-shapes) gives that row.
Phase 3 adds the precondition of the same row, and the import adapter of
this phase adds `entry_digest`.

Three other records read the manifest:

- A waiver on an imported tool is keyed `(server, tool, entry_digest)`. A
  live digest that differs voids it. The
  [hub policy table](DESIGN-2972.md#14-policy-table) holds
  that rule. The `mcp` waiver variant shipped in phase 0, so the adapter
  adds matching only (#2981). Every waiver carries `kind`, so the #3058
  branch that adds an origin with `serde(default)` is withdrawn.
- An operator-pinned manifest entry is one of the two trusted bases for R.
  The [hub units section](DESIGN-2972.md#15-units-and-the-pivot-rule)
  holds that rule.
- An imported tool's `Refused` is `Unknown` unless an operator manifest
  entry says otherwise. The
  [phase 2 outcome kinds](DESIGN-2972-2-unknown-outcome.md#54-outcome-kinds)
  hold that rule.

**As built (#3056).**

- `mcp_import::McpTool` is the adapter of one pair. `McpTool::new` applies
  an entry only when the live definitions match its pins. A definition off
  its pin applies no entry, so the tool gates at the top cell.
- A server hint only raises the scope of an entry. `openWorldHint: true`
  raises it to `External`. `readOnlyHint: false` and
  `destructiveHint: true` raise a scope below `Write` to `Write`. A missing
  hint raises nothing, because MCP reads a missing `destructiveHint` as
  true. No hint changes the class. MCP defines `destructiveHint` apart from
  compensation, as [section 5.2](#52-export-hints) says for export.
- A `Residue` grant with no inverse gives `Irreversible`. The adapter did
  not compensate then, so the lift kept every bound at `Irreversible`.
  Issue #3063 adds the proof of an inverse. Only a proved inverse keeps
  `Residue`.
- The adapter type is the sealed pinned value. `declared_class` reads an
  adapter whose entry applies as the second trusted basis for R. A wrapper
  that forwards an adapter is another type, so it gains nothing.
- The input schema of the server is untrusted text in each prompt, as the
  description is. A canonical schema over `MAX_INPUT_SCHEMA`, 16 KiB, falls
  back to an open object. The description is cut at `MAX_DESCRIPTION`.
- A pinned read is not a trusted read yet. The speculative rule (V10) and
  the Local role need a `HarnessVerified` basis, and V10 also needs
  `Clean`. An imported tool is `Declared` and never `Clean` (O25). So a
  draw or a probe under `Enforce` refuses each imported tool, a pinned
  `ReadOnly` entry included. Admitting a pinned read needs a recorded fact
  and a change to V10, as question 30 of the hub asks for the Local list.

**As built (#3057).**

- The adapter checks both pins at each first list and after each
  `tools/list_changed`. `McpTool::new` checks the listing that builds it,
  so a restart checks again. A transport counts a new session as a change
  (`ListChanges::session_started`), so the first list of a session checks
  again too.
- Between a notification and its recheck the definitions are unknown. So
  the pair reads as `(External, Irreversible)`, with no flag and no R
  basis, until `McpTool::refresh` lists again.
- The tool-call activity checks a stale pinned pair again before it reads
  the live class of an opted-in call (`AgentHarness::refresh_imported`).
  The listing ends inside the stage budget of the call. So a
  `tools/list_changed` for another tool does not raise the class of the
  call, and only a real diff demotes the pair. The send checks the pair
  again too. A failed listing leaves the pair stale, so the call reads as
  top and fails closed.
- A diff of either digest demotes the pair. So does a forward or an
  inverse that the server no longer lists. `Demotions::demote` is the one
  call that demotes a pair, keyed `(server, tool, entry_digest)`. A later
  check that finds a pair untrue, such as a failed undo, calls it too.
- A demotion holds until a new pin. No listing lifts it, because a server
  that changed a definition once can change it again. A new pin is an
  entry with a new digest, so it is a new key.
- Every path reads the entry through `McpTool::entry`, so a stale or
  demoted pair reads as top on each one: the class, the flags and the
  trusted R basis.
- The demoted set lives in the client, with no database table (O26). A
  restart forgets it, and its first list checks both digests again. A
  durable record of the demotion would be the `mcp` key of
  `AgentState.demoted`. Phase 4 does not build it, as the known limits of
  [section 10](#10-gate-and-what-it-ships) say.
- Each worker holds its own demoted set. A drift demotion repeats on each
  worker, because each one lists and finds the same diff. An undo demotion
  does not repeat. A failed, mismatched or unconfirmed undo demotes the
  pair only on the worker that ran `agent_tool_compensate`. Another worker
  still applies the entry until its own check finds a fault. So "a
  demotion holds until a new pin" is true per worker only.
- A real diff, or a failed listing, after the gate records a class above
  the bound of the call. The violation rule of phase 1 then demotes the
  tool in the run tree. That rule runs in every mode where the mode is on,
  `Shadow` included, as for a native tool. It is not a decision of phase
  3, so `RevRun::acts` does not gate it.

**As built (#3058).**

- A waiver matches a call by the live key of its tool,
  `reversibility::live_key`. The key of an imported tool is the `mcp` key
  of its server, its tool on the server and its live entry digest. Any
  other tool has the `native` key of its name.
- So a `native` waiver never matches an imported tool, whatever name the
  harness shows. An `mcp` waiver matches only its exact pair and digest.
  An alias keeps the key of its pair.
- A stale pair, a demoted pair and a pair with no entry have no live key,
  so no waiver lowers them. A waiver on the top cell therefore does not
  survive drift, and the tool asks again. A new pin has a new digest, so
  it needs a new waiver.
- Every waiver carries `kind`, and every stored waiver is `native` or
  `mcp`. So no origin field is added, and an old waiver decodes as
  `native`, as it always did.
- A wrapper that forwards an adapter is another type. It is compiled-in
  code of the operator, so it keeps the `native` key of its own name, as
  it gains no trusted R basis either.
- The workflow still filters the waivers of a run by the tool names of its
  mandate, and an `mcp` waiver names the tool on the server. Under a
  mandate, an `mcp` waiver of an aliased tool is dropped, which only
  raises a cell.

**As built (#3059).**

- The adapter fills the params that the entry names as `key_param` and
  `precondition_param` (`mcp_import::fill`). The key param gets the forward
  key of the call, `ToolContext::effect_key`. The precondition param gets
  `ToolContext::precondition` in its wire form.
- A call whose model arguments set either param is refused before the send,
  whatever the value. A precondition of an unknown kind is refused too.
  Each refusal is `ErrorKind::Refused`, because nothing was sent.
- The model sees neither param. The adapter drops both from the
  `properties` and the `required` list of the schema that the model reads.
- The fill reads the entry of the manifest while the pair is stale or
  demoted too. It grants nothing: it refuses a model value and sends a
  value of the harness. So a drift never lets the model aim the call.
- `execute_effect` echoes the precondition that it put in the param. The
  echo proves the wiring only, because the server is untrusted. A call
  with no precondition param echoes none, so the effect route records a
  missing echo.
- The adapter does not capture yet, so the effect route refuses a
  precondition for it. The precondition fill therefore acts only once a
  capture of an imported tool exists. The classify read of #3063 runs in
  the effect activity, not as a capture, so it does not change this.
- The fill and the refusal are not a decision of the mode. They make the
  call of the adapter, as the argument check of the client does. An
  imported tool is new surface, so they hold in every mode, `Off`
  included.

**As built (#3060).**

- The adapter maps each JSON-RPC error of the server and each `isError`
  result to `ErrorKind::Tool`. The call may have acted, so its kind is
  `Unknown`.
- Only an entry that applies and sets `trusts_refusal` reads a code of
  `REFUSAL_CODES` as `Refused`. These are the parse error, the invalid
  request, the unknown method and the invalid params. Any other code can
  come after the tool ran. An `isError` result is an error of the tool run.
  So both stay `Tool` under every entry.
- A stale or demoted pair applies no entry, so it trusts no refusal.
- The sealed marker of an imported tool is its concrete adapter type, as
  for `pinned`. The classifier reads it. A `Refused` of an imported tool is
  basis 4 only in two cases: the adapter refused the call before the send,
  or the entry that applies trusts a refusal.
- A refusal before the send carries a mark that only crate code sets. It
  covers a model value for a filled param and a request that the client did
  not send. Nothing reached the server, so a first start records
  `NoEffect`.
- The mark proves only that this attempt sent nothing. After an earlier
  start, that start may have sent the forward. So each refusal of an
  imported tool after an earlier start is a refused re-run, `Unknown` with
  the cause `rerun` (V12), as a harness refusal is. That holds for the
  classify read of a re-run, a digest mismatch, a cancel, an expiry and a
  server refusal that the entry trusts.
- A wrapper that forwards an adapter is compiled-in code of the operator,
  so its refusal stays basis 4.
- An imported `ReadOnly` entry has basis `Declared`, so it is not a trusted
  read. A failure of a pinned read is `Unknown`.
- The transport asks for an authorization before each send
  (`ImportTransport::authorization`), with the principal of the call. That
  is the only ask of the adapter, and nothing reaches the server before it.
  An answer of the server that asks for one is a failure after the send, so
  it is `Tool` and `Unknown` (R8).
- The kind changes no decision under `Shadow`. Only the pending fold under
  `Enforce` acts on an `Unknown` kind, as for any tool. The pre-send ask
  holds in every mode, as the ask of a compiled-in tool does.

**As built (#3061).**

- The model-turn activity reads the digest of the entry that applies in the
  same pass as the class of the call. `ModelTurn.entry_digests` keys each
  digest by the index of its call. A tool with no entry, a stale pair and a
  demoted pair have no live entry, so they record none.
- The workflow copies the digest into `ToolCallRequest.entry_digest`. It
  never reads the live manifest, so a manifest change after the decision
  replays unchanged.
- Only a run where phase 3 acts records or copies a digest, as for the
  captures and the undo intents. A `Shadow` run records none, so its
  imported calls take the plain route.
- A request with a digest goes to `agent_tool_effect`. That route passes
  the digest to the tool in `ToolContext::entry_digest`. It refuses a
  digest of another shape, and a digest for a tool that is not an adapter.
  The plain route refuses a digest.
- The adapter compares the digest with its live entry after its recheck of
  a stale pair. When they differ, it refuses the send before anything
  reaches the server, so the call is `NoEffect` on a first start. A benign
  `tools/list_changed` passes, because the activity checks the pair again
  before the bound re-check, and the send checks it again.
- A reconcile can run the forward again, so `agent_tool_reconcile` passes
  the digest of the forward to the tool too. A changed entry then refuses
  the re-run, and the outcome stays `Unknown`. The undo of #3062 reads the
  digest in `agent_tool_compensate`. No other activity reads it.
- Within one adapter, the live entry is the pinned entry or none. So a
  differing digest comes from another manifest, on another worker or after
  a restart.
- The activity reads the class and the digest one after the other. A
  notification between the two reads can leave a class with no digest. The
  call then takes the plain route, and the bound re-check still applies.
- A worker from before #3061 drops the unknown field and runs the call with
  no digest check. Phase 4 adds no patch id, so the drain precondition of
  [hub section 2.3](DESIGN-2972.md#23-drain-precondition-and-old-workers)
  covers it.
- The digests are part of the turn, so they count toward the result cap. A
  turn that does not fit with them becomes the oversized turn.
- `Inverse::Mcp` already holds an `entry_digest` (phase 3). The token of
  #3063 takes the digest from `ToolContext::entry_digest`, and the undo of
  #3062 compares it with the live entry.

**As built (#3062).**

- `agent_tool_compensate` compares three digests before the inverse: the
  digest that the forward recorded, the digest that an `Inverse::Mcp` names
  and the live digest of the tool. They must agree. A mismatch gives
  `Refused { code: "entry_digest_changed" }`, which settles the token, so
  the pass stops and escalates.
- The check comes before the compensate flag. So it holds for an entry with
  no proof too, and a changed entry is named as such.
- A tool that is not an adapter has no live digest. So it refuses a forward
  or a token that names a digest. A wrapper is such a tool. A call with no
  digest anywhere keeps the checks of phase 3.
- A stale pair is checked again before the comparison, as the forward send
  does. A pair whose listing fails gives `entry_unchecked`. That code keeps
  the token open, because nothing proves a change. A demoted pair never
  applies again, so it gives `entry_digest_changed` even while stale.
- A mismatch and a failed inverse demote the pair that the forward recorded,
  with `Drift::Undo`. The adapter must still pin that entry. A forward of
  another pin demotes nothing, because the live pin is a new decision of
  the operator, not the pair of the forward.
- A failed inverse is an error that is not an ask, a timeout, a refusal of
  the tool or an unknown end. `Expired`, `Conflict`, `Erased` and
  `Unsupported` speak of the token, the target or the source, so they
  demote nothing. A refusal before the send reached no server, so it
  demotes nothing either. A retry of an idempotent inverse counts only on
  its last attempt.
- Every demotion needs a recorded digest. Only a run where phase 3 acts
  records one, so a `Shadow` run demotes nothing.
- Live undo, end compensation, the readback and the post-terminal
  `agent_compensation` run each run `agent_tool_compensate`. So the one
  check holds on every path. A refusal after an earlier start gives
  `InDoubt` (#2975).
- The compensate context carries the recorded digest in
  `ToolContext::entry_digest`, so the inverse of #3063 can read it.
- The failed-inverse demotion became reachable through the harness with
  the inverse of #3063.

**As built (#3063).**

- `Entry::proof` gives what admits the inverse of an entry. An inverse of
  `$.args` and `$.key` targets needs a classify read (`Proof::Classify`).
  An inverse with a `$.result` target needs a key readback
  (`Proof::Readback`). A classify read does not confirm a result target,
  because it runs before the forward. Any other entry has `Proof::None`.
- With `Proof::None`, the class reads as `Irreversible`, `compensates()` is
  false, no token is minted, and an undo is `Unsupported`.
- A proved entry keeps `Residue` at best. `compensates()` is true, so a run
  where phase 3 acts lifts its bound and sets its undo intent.
- A readback proof raises a scope below `Write` to `Write`. The result
  target is unconfirmed at the decision, so the table asks for the forward
  at any scope.
- The classify read (`EntryConfig::classify`) names a read tool, its digest,
  its params from `$.args` and `$.key`, and the `present` pointer of its
  answer. The adapter runs it in `agent_tool_effect`, after the digest
  check and before the send. The capture activity is not used, because its
  before-image does not reach the effect route.
- A read that answers `true` at `present` means that the target already
  holds the effect. The forward still runs. It mints a token whose inverse
  is `Inverse::Discard`, as the no-op memory `add` of phase 3 does. Its
  undo is `AlreadyRestored` and sends nothing. A token-less success of a
  call whose bound role is C would land as P, a violation that strikes the
  unit and demotes the tool. A read that answers `false` mints the inverse.
- A classify read on an entry with a readback proof decides the token too.
  A target that already held the effect mints the no-op token, so an undo
  never takes back an object that existed before the run.
- A read that fails, a read of another shape, and a re-run refuse the
  forward before the send. A first start records `NoEffect`. A re-run
  cannot read the prior state, because an earlier attempt may have acted,
  so it records a refused re-run (#3060). The decision lowered the class on
  the proof, so the forward never runs without it.
- The key readback (`InverseConfig::readback`) names a read tool, its
  digest and its params. One param at least maps from `$.key`. An `$.args`
  param must also be the source of a target param, because the
  compensation reads its value from the token.
- The token is minted in `execute_effect`, only for a call that carries its
  recorded entry digest. It holds `Inverse::Mcp` with that digest, the
  inverse tool and the bound arguments. A `$.result` value reads the
  structured result of the forward only. Arguments over
  `MAX_INVERSE_ARGS`, 2048 bytes, mint no token, and the result cap can
  still drop a token.
- At compensation the adapter checks that the token names its digest, its
  inverse tool and exactly its target params, and that a `$.key` param
  holds the forward key. The transport may then ask for an authorization.
- A readback proof reads the effect of the forward key. Each result target
  binds only when the structured result of the read holds the same value at
  the same pointer. A read that fails or finds nothing gives `Unsupported`.
  A read that gives another value gives `Unsupported` and demotes the pair
  with `UndoFault::Unconfirmed` (R28). A miss of an eventually consistent
  read costs an escalation only.
- The inverse then runs. A success gives `Restored`. An error and an
  `isError` answer give a failed inverse, which demotes the pair (#3062).
- Each read pins its definition. `Entry::check_reads` checks each read at
  every recheck, so a read that drifts or goes missing demotes the pair.
  Each read is part of the entry, so it changes the entry digest.
- Every read, token and refusal of this block needs a recorded entry
  digest. Only a run where phase 3 acts records one, so a `Shadow` run
  changes no decision here.

### 5.2 Export hints

Both export routes publish `#[workflow(mcp)]` workflows, not agent tools
([section 2](#2-facts-found-before-the-plan)). A workflow has no class
today.

- A new `reversibility` argument of `#[workflow(mcp)]` sets the class of a
  workflow. `McpWorkflowDescriptor` carries it.
- Each `start_{wf}` tool emits `destructiveHint: true` and
  `idempotentHint: false` by default.
- The class sets neither hint. MCP defines `destructiveHint: false` as
  "only additive updates". A `Clean` workflow can overwrite data and
  restore it, so the class does not prove that guarantee.
- A separate `additive_only` argument of `#[workflow(mcp)]` sets
  `destructiveHint: false`. It means that a start never overwrites or
  deletes existing data.
- A separate `idempotent` argument sets `idempotentHint: true`. It means
  that a repeated start with the same input has no effect beyond the first
  start. A compensable workflow can still create a new object on each
  start. This matches the split of `reversibility()` and `idempotent()` on
  a tool.
- The descriptor publishes the class under the vendor `_meta` key
  `io.autumn-harvest/reversibility`, beside the existing
  `io.autumn-harvest/idempotencyKey` (`mcp_tasks.rs:54`). A client that
  reads the key gets the class. A client that does not read it sees only
  the conservative hints.
- The Tasks route reads the descriptor (`mcp_tasks.rs:844-882`,
  `:1260-1274`). It emits both hints as literals, plus the `_meta` class
  key.
- The workflow-tool route emits what autumn-web 0.12.0 emits: `title` and
  `readOnlyHint: false` on each `start_{wf}`, and no other hint or class
  key.
- MCP reads a missing `destructiveHint` as true and a missing
  `idempotentHint` as false. So that route stays conservative. It loses only
  `additive_only`, `idempotent` and the class key, and it never lowers a
  hint.
- A DAG start is not on the Tasks route (`mcp_tasks.rs:814-815`). So a DAG
  start always shows only the default hints.
- `build_tool_api_doc` keeps `..Default::default()` (`mcp_tools.rs:872`). A
  later autumn-web field then compiles unchanged, and the bytes stay the
  same until the plugin sets the field.
- A static `agent_authority` is refused. autumn-web reports it as a proved
  effect set, and no analyser proved one.
- [Open question 27](#11-open-questions) holds the answer and the later
  step (#3053).

**As built (#3064).**

- `#[workflow(mcp)]` takes `reversibility = "clean" | "residue" |
  "irreversible"`, `additive_only` and `idempotent`. Each flag is bare or a
  boolean literal.
- The macro refuses each argument without `mcp`, in any order of the
  arguments. It also refuses a second copy, a class outside the three and
  a flag that is not a boolean literal. `unknown` is the agent wire value
  of an unreadable class, so a workflow cannot declare it.
- The core types are `McpHints` and `McpReversibility` (module
  `mcp_hints`). `WorkflowInfo::mcp_hints` holds them, with
  `McpHints::DEFAULT`, the const `with_*` builders and
  `WorkflowInfo::with_mcp_hints`. `McpHints` is `#[non_exhaustive]`.
- The core crate never reads the field. `RegisteredWorkflowRecord` does
  not carry it, so `GET /workflows/registered` is unchanged.
- The `#[dag]` shadow `WorkflowInfo` and `DagInfo::as_workflow_info` set
  the default. A DAG start always shows only the default hints.
- `McpWorkflowDescriptor` does not carry the hints yet. #3065 adds them to
  the descriptor and to the Tasks route.

**As built (#3065).**

- `McpWorkflowDescriptor::mcp_hints` carries the hints. `collect_descriptors`
  reads `WorkflowInfo::mcp_hints`. A DAG descriptor always gets
  `McpHints::DEFAULT`, even when a hand-built `WorkflowInfo` of the same name
  has hints.
- The Tasks route copies the hints into its `TaskTool`. Each `start_{wf}` in
  `tools/list` sends `readOnlyHint: false`, `destructiveHint` and
  `idempotentHint` as literals. `destructiveHint` is `!additive_only`, and
  `idempotentHint` is `idempotent`. The class sets neither hint.
- A declared class adds `_meta` with one key,
  `io.autumn-harvest/reversibility` (`mcp_tasks::REVERSIBILITY_META`). Its
  value is the wire name. A tool with no class sends no `_meta` object.
- The workflow-tool route ignores the field. #3066 asserts its absence.
- The route sends no SQL and adds no `WorkflowEvent` variant, migration or
  patch id. Only the `tools/list` bytes of the Tasks route change.
- `docs/mcp-tools.md` documents the hints under "Export hints (issue
  #3065)" in its Tasks section.

**As built (#3066).**

- #3053 chose option C, so the workflow-tool route emits no export hint.
  The plugin code of that route is unchanged.
- `a_workflow_tool_with_no_class_is_destructive` in
  `mcp_tools_http_tests.rs` lists five hinted workflows beside one with no
  declaration. They cover a class only, `additive_only`, `idempotent`, all
  three together and explicit `= false` flags.
- Each `start_{wf}` must carry `readOnlyHint: false`. It must carry no
  `destructiveHint`, no `idempotentHint` and no class key. No tool on the
  route may carry the `_meta` class key.
- The check is per key, so a hint that a dependency bump adds turns it red.
  A mutation that sends a start tool as a `DELETE` doc turned it red on
  `destructiveHint`.
- At option A, this absence check goes, and the Tasks route assertions
  cover both routes ([question 27](#11-open-questions)).

## 6. Replay and upgrade

Phase 4 adds no new `WorkflowEvent` variant, no writer of `harvest_events`
and no migration. The
[hub patch table](DESIGN-2972.md#22-patch-ids) lists no patch
id for phase 4. The manifest lives in operator config, so a manifest change
needs no database change. The recorded `entry_digest` detects drift instead.
The [hub replay and upgrade section](DESIGN-2972.md#2-replay-and-upgrade)
holds the mode, the patch ids and the drain precondition.

## 7. Verus proof targets

Phase 4 has no Verus target. The
[hub Verus index](DESIGN-2972.md#4-verus-proof-targets)
lists the targets of the other phases.

## 8. Acceptance criteria

- An imported MCP tool with no manifest entry gates as
  `(External, Irreversible)`.

The [hub acceptance criteria](DESIGN-2972.md#5-acceptance-criteria)
hold the two criteria that span every phase.

## 9. Tests

| File | Case | Phase |
|---|---|---|
| MCP adapter unit tests | A missing entry fails closed. A changed definition demotes its pair. The adapter refuses a constant, model text or an unconfirmed `$.result` target. A digest mismatch refuses an undo. `readOnlyHint = true` with no entry gates as top. `idempotentHint = true` sets neither `idempotent()` nor `reconciles()`. A forward that was a no-op does not compensate. After drift, a waived tool asks again. | 4 |
| `crates/autumn-harvest-plugin` tests | On the Tasks route, each `start_{wf}` tool emits `readOnlyHint: false`, `destructiveHint: true` and `idempotentHint: false` with no declared class, and no `_meta` class key. A declared class leaves both hints at those values and sets `_meta` `io.autumn-harvest/reversibility`. Only `additive_only` sets `destructiveHint: false`. Only `idempotent` sets `idempotentHint: true`. On the workflow-tool route, each `start_{wf}` tool has `readOnlyHint: false` and no `destructiveHint`, `idempotentHint` or class key, under every declaration. That row checks absence, so a dependency bump that emits a hint turns it red. | 4 |

## 10. Gate and what it ships

- Ships: the import adapter and the manifest.
- Ships: the `reversibility` argument of `#[workflow(mcp)]`, carried by
  `McpWorkflowDescriptor`, and the export hints that it sets.
- Ships: the export hints on the Tasks route only. The workflow-tool route
  keeps the gap of [question 27](#11-open-questions).
- Gate: the phase 4 rows of [section 9](#9-tests).
- Risk retired: an external tool enters at top, and only a person lowers it.

Phase 4 also passes the audits of the
[hub phased plan](DESIGN-2972.md#61-audits-every-phase-passes).

Status (#3067): the gate closes. Each case of the phase 4 rows of
[section 9](#9-tests) passes, and the hub audits pass. Phase 4 has no Verus
target. The hub phase index reads `landed`. The
[upgrade guide](../upgrading/agent-mcp-import.md) lists each change that an
app sees, and section 29 of the
[agent guide](../agent-adapter.md#imported-mcp-tools-phase-4) tells an
operator how to pin an imported tool.

**Gate walk (#3067).** Each case of the phase 4 rows of section 9 has a row
here. `crates/autumn-harvest-agent/tests/reversibility_docs.rs` checks that
each case has a row and that each named test exists in its file.

| Case | Tests | File |
|---|---|---|
| A missing entry fails closed. | `a_missing_entry_fails_closed` | `crates/autumn-harvest-agent/src/mcp_import/tests.rs` |
| A changed definition demotes its pair. | `a_changed_definition_demotes_its_pair`, `an_inverse_drift_demotes_its_pair`, `a_read_drift_demotes_its_pair`, `a_benign_list_changed_keeps_the_pinned_class_of_a_call` | `crates/autumn-harvest-agent/src/mcp_import/tests.rs` |
| The adapter refuses a constant, model text or an unconfirmed `$.result` target. | `the_manifest_refuses_a_constant_or_model_text_target`, `the_manifest_refuses_an_unconfirmed_result_target`, `an_unconfirmed_result_target_is_refused` | `crates/autumn-harvest-agent/src/mcp_import/tests.rs` |
| A digest mismatch refuses an undo. | `a_digest_mismatch_refuses_an_undo`, `an_undo_rechecks_a_stale_pair`, `a_native_tool_refuses_an_imported_undo` | `crates/autumn-harvest-agent/src/mcp_import/tests.rs` |
| `readOnlyHint = true` with no entry gates as top. | `a_read_only_hint_with_no_entry_gates_as_top` | `crates/autumn-harvest-agent/src/mcp_import/tests.rs` |
| `idempotentHint = true` sets neither `idempotent()` nor `reconciles()`. | `an_idempotent_hint_sets_neither_flag` | `crates/autumn-harvest-agent/src/mcp_import/tests.rs` |
| A forward that was a no-op does not compensate. | `a_no_op_forward_does_not_compensate`, `a_no_op_forward_lands_as_c_with_a_discard_token`, `a_classify_read_decides_the_token_of_a_readback_entry` | `crates/autumn-harvest-agent/src/mcp_import/tests.rs` |
| After drift, a waived tool asks again. | `after_drift_a_waived_tool_asks_again` | `crates/autumn-harvest-agent/src/mcp_import/tests.rs` |
| On the Tasks route, each `start_{wf}` tool emits `readOnlyHint: false`, `destructiveHint: true` and `idempotentHint: false` with no declared class, and no `_meta` class key. | `a_start_tool_with_no_class_is_destructive` | `crates/autumn-harvest-plugin/tests/mcp_tasks_http_tests.rs` |
| A declared class leaves both hints at those values and sets `_meta` `io.autumn-harvest/reversibility`. | `a_declared_class_sets_only_the_meta_key` | `crates/autumn-harvest-plugin/tests/mcp_tasks_http_tests.rs` |
| Only `additive_only` sets `destructiveHint: false`. | `only_additive_only_clears_the_destructive_hint`, `all_three_declarations_compose` | `crates/autumn-harvest-plugin/tests/mcp_tasks_http_tests.rs` |
| Only `idempotent` sets `idempotentHint: true`. | `only_idempotent_sets_the_idempotent_hint`, `all_three_declarations_compose` | `crates/autumn-harvest-plugin/tests/mcp_tasks_http_tests.rs` |
| On the workflow-tool route, each `start_{wf}` tool has `readOnlyHint: false` and no `destructiveHint`, `idempotentHint` or class key, under every declaration. | `a_workflow_tool_with_no_class_is_destructive` | `crates/autumn-harvest-plugin/tests/mcp_tools_http_tests.rs` |
| That row checks absence, so a dependency bump that emits a hint turns it red. | `a_workflow_tool_with_no_class_is_destructive` | `crates/autumn-harvest-plugin/tests/mcp_tools_http_tests.rs` |

The other items of the gate:

| Gate item | Where it lives |
|---|---|
| The criterion of [section 8](#8-acceptance-criteria) | `a_missing_entry_fails_closed` asserts the top class, and that an `Enforce` model turn asks for the call. |
| [Hub criterion 1](DESIGN-2972.md#5-acceptance-criteria), phase 4 share | `a_run_that_does_not_act_records_no_entry_digest` and `a_manifest_change_after_the_decision_replays_unchanged` in `tests/agent_reversibility.rs`, and the strict replay tests of that suite. A run that registers no imported tool derives each class as before. |
| Hub criterion 2, phase 4 share | No `WorkflowEvent` variant, no writer of `harvest_events`, no migration, no patch id and no change to `CLAUDE.md` since phase 3. |
| Hub criterion 3, phase 4 share | The import adapter sends no signal, so phase 4 adds no ingress ([section 2](#2-facts-found-before-the-plan)). `audit signal-send-sites` passes. |
| Verus | Phase 4 has no target ([section 7](#7-verus-proof-targets)). The kernel body of `trusted_retriable` is unchanged, so its Verus copy is too. |
| [Hub audits](DESIGN-2972.md#61-audits-every-phase-passes) | `comment-hygiene`, `ledger-profiles`, `diesel-table-width`, `root-files`, `corpus-link-check` and `signal-send-sites` |
| Analyser gate | The strict `harvest-verify` run of `autoresearch` and `autumn-harvest-agent` analyses 11 workflows and proves 11. |

**The V5 revisit.** Phase 0 noted that a trusted R `External` call runs
after a pivot. An operator-pinned entry with `retriable` and `idempotent`
is such a call. The pivot rule lets it run in a committed unit. Its cell
`(External, Irreversible)` still asks, and only an `mcp` waiver keyed by its
digest lowers it. The pin and the waiver are both acts of a person, so the
retired risk of this section holds.

**Known limits.** None is a case of section 9. Each one fails closed,
except the per-worker scope of a demotion of the client, which this
list states as a limit.

- The violation rule of phase 1 keys a run demotion of an imported tool by
  its model name, as for a native tool. The
  [hub wire rule](DESIGN-2972.md#13-wire-shapes) states this as built. The
  writer and the reader agree, so the demotion holds. A new pin does not
  lift it, and a clear with `--mcp` matches no entry. An operator clears it
  with `--tool <name>`. The workflow records the digest, but not the server
  or the tool on the server. Issue #3119 tracks the fix.
- A demotion of the client is per worker. An undo demotion stays on the
  worker that ran the undo ([As built (#3057)](#51-mcp-manifest)). Another
  worker can still run the forward under its entry, and the waiver keyed by
  that entry still matches. An undo that fails there demotes the pair on
  that worker too. Issue #3119 tracks the fix.
- Phase 4 ships no network `ImportTransport`. The operator writes one, as
  the guide says. Issue #3120 tracks a shipped HTTP transport.
- A draw or a probe under `Enforce` refuses each imported tool, a pinned
  read included ([As built (#3056)](#51-mcp-manifest)).
- The adapter does not capture, so the precondition fill does not act
  through the harness yet ([As built (#3059)](#51-mcp-manifest)).
- A timeout of the client records the unknown cause `tool_error`, not
  `timeout`.
- The workflow-tool route keeps the hint gap of
  [question 27](#11-open-questions).

## 11. Open questions

The hub keeps the numbers of the open questions. This record owns this one.
#3053 closed it.

**27.** Does autumn-web's route API carry tool annotations, so that the
workflow-tool route can emit `destructiveHint`?

Closed by #3053: option C, the Tasks route only, with the gap documented.

- No autumn-web release up to 0.12.0 carries tool annotations. This phase
  cannot publish one, so option A is the later step.
- A static `agent_authority` reports provenance `provable` for effects that
  nothing proved
  (`autumn-web-0.12.0/src/agent_authority/manifest.rs:1211-1220`). A
  `Reversible` grant would also clear `destructiveHint` with no proof. So
  option B is a false proof claim.
- The workflow-tool route carries `title` and `readOnlyHint: false` and no
  other hint. MCP reads that as destructive and not idempotent, so the gap
  fails safe. The class reaches a client on the Tasks route only.
- The destructive test row asserts literal hints on the Tasks route. On the
  workflow-tool route, it asserts that no `destructiveHint`,
  `idempotentHint` or `_meta` class key exists.
- The later step: an autumn-web issue asks for one optional `ApiDoc` field
  that carries the two hints and `_meta` pairs. The verb floor stays, so a
  declared `false` cannot clear a `DELETE`. Harvest then bumps
  `crates/autumn-harvest-plugin/Cargo.toml:109` and `:210`, and fills the
  field for start tools from the shipped descriptor.
- At that step, the absence row goes, the hint rows cover both routes, and
  `docs/mcp-tools.md` drops its gap bullet. This record links the
  autumn-web issue once someone with access opens it.
