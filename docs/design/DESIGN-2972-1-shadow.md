# Design — reversibility of agent writes, phase 1: shadow first

This record is phase 1 of the
[write-reversibility design](DESIGN-2972.md), the hub.
[ADR 0023](../adr/0023-write-reversibility.md) records the decision. The hub
holds the shared model, the corrections, the conflicts and the phase index.
Where this record and the hub differ, the hub wins.

Tracking issue: #2972. This record read the facts below at commit `6c94681`.

**Phase 1 adds no new `WorkflowEvent` variant and no migration.** An
opted-in task records the `agent_reversibility` marker and the value
patches. The harness allows `Shadow` only. A run that does not opt in records
the same bytes as before.

---

## 1. Problem

No engine surveyed in the report lets a step declare itself a pivot. Harvest
records every decision before it runs and proves small kernels in Verus. So
it can enforce the saga rule: compensable steps, then at most one pivot, then
retriable steps only.

Phase 1 measures that rule under `Shadow` before any behaviour changes. The
[hub problem](DESIGN-2972.md#01-problem) states the larger gap. The
[hub units section](DESIGN-2972.md#15-units-and-the-pivot-rule) defines a unit, its roles
and its phase machine.

## 2. Facts found before the plan

A short path is under `crates/autumn-harvest-agent/src/`, unless the path
names another crate.

**Run tree, ops and units**

- `Tree` is the state that every agent of one run tree shares
  (`workflow.rs:403-428`). `drive` keeps one `Tree` across follow-up
  segments (`workflow.rs:666`, `676-688`).
- An inline delegation runs on the parent `&mut Tree`
  (`workflow.rs:2826-2830`). Fan-out siblings are concurrent child
  workflows (`workflow.rs:3101-3104`, `3207-3209`).
- `round_plan` takes `task.parallel_children` (`workflow.rs:1802`). A bound
  under 2 gives `Step::Skip` for each call and no `SerialReason`
  (`fan_out_plan.rs:51-57`).
- Each durable op builds its `Tree` from `AgentState` and folds it back
  (`agent/mod.rs:2923-2983`). The entity checkpoints by continue-as-new only
  between ops (`crates/autumn-harvest/src/entity.rs:604-648`).
- A `Completed` segment books a follow-up into one `followup_due_ms`
  (`agent/mod.rs:2614-2621`). A `UserMessage` leaves it in place
  (`agent/mod.rs:2252-2305`).

**PeerReply, mandate wire and DelegationRecord**

- `PeerReply` is `#[serde(default)]` (`agent/mod.rs:530-546`). The mandate
  wire refuses an unknown key (`mesh.rs:776-814`). `DelegationRecord` has
  no effect field (`mesh.rs:1062-1110`).

O22 and the durable-peer roles of [section 5.4](#54-durable-peers) rest on
this fact. The [hub facts](DESIGN-2972.md#02-facts-found-before-the-plan-shared-by-several-phases) state that
`AgentState` is `#[serde(default)]`, so an old worker drops a new field at a
checkpoint. They also state how `decide()` and `gated_call` act on each
recorded decision.

## 3. Options and decisions

[K9 in the hub](DESIGN-2972.md#03-corrections-to-the-report) puts unit state in `Tree`,
not in `Progress`. [K10 in the hub](DESIGN-2972.md#03-corrections-to-the-report) enforces
the speculative rule under `Enforce` and records it under `Shadow`.

| # | Option | Verdict |
|---|---|---|
| O19 | Unit = the run tree only. | Rejected. A follow-up would start clean after a pivot. |
| O20 | Unit = one op lineage, with state in `Tree` and a seed for follow-ups. | **Chosen.** |
| O21 | Unit = the life of a durable agent. | Rejected. A heartbeat agent could act once. |
| O22 | Trust a `PeerReply.pivoted` field. | Rejected. Old senders drop it. |
| O23 | Pivot from the bound only, or from the outcome only. | Rejected. A hybrid gates on the bound and moves on the outcome. |
| O24 | `unit_boundary` as a tool or a signal. | Rejected. A person's approval of a pivot-rule Ask is the boundary. |

O24 trusts that only a person with the answer grant sends an approval.
Today any caller that may send an ordinary signal can send one. The
[hub section 1.6](DESIGN-2972.md#16-reserved-signal-namespaces) closes
that gap with its own fix. This phase does not depend on the fix, because
`Shadow` changes no decision. Phase 2 depends on it, because it first
allows `Enforce`.

## 4. Reverse brainstorm

| # | Failure | Answer | Phase |
|---|---|---|---|
| R11 | An old activity worker drops `rev` under `Enforce`. | The outcome has no kind. The workflow counts the call as P. A second such call moves the unit to `Breached`. | 1 |
| R13 | A new enum value reaches an older replayer. | The activity emits only values inside the recorded vocab. A catch-all fails the workflow task. | 1 |
| R14 | A run in flight at deploy starts tracking mid-run. | The workflow reads the mode only at run start or op start, behind a signal probe and a patch. | 1 |
| R15 | The model books a follow-up to get a fresh pivot budget. | The follow-up inherits a seed that is `Committed` after any shared step. | 1 |
| R16 | An old worker drops the follow-up seed. | A follow-up with no seed starts `Committed`. | 1 |
| R17 | N parallel children each send an email. | Under `Enforce` the fan-out bound is 1. The children run inline on the shared `Tree`. | 1 |
| R18 | A durable peer pivots, and no reply comes. | The caller counts P when the send succeeds (`workflow.rs:3406`). | 1 |
| R19 | A tool declares `Residue` but returns no token. | A violation demotes the tool and raises the phase. `Breached` makes each later shared step Ask. | 1, 3 |
| R20 | A draw with `draw_effects = {write}` runs N irreversible writes. | Under `Enforce` the activity denies them. Today `draw_task` keeps `Write` and `External` when the operator allows them (`sampling/draws.rs:279-295`). Under `Enforce`, `draw_task` will clamp `allowed_effects` to read-only, gated by the `agent_reversibility` patch and the recorded mode. | 1 |
| R21 | An app `by_name` Allow lowers the table. | The table is its own `Strictest` layer. | 1 |
| R22 | A waiver enters through an overlay, an op or refine. | `GATE_KEYS` (`waivers`, `attended`, `reversibility`) sits beside `POLICY_KEYS` (`refine/policy.rs:59-67`). `policy_key` checks both, so an `AgentOp` refuses each key. Overlays, `ProposeRequest` and refine decisions already refuse unknown keys. All three keys land in one release (#2981). | 1 |

This record owns R11 and R13 to R22. R12 lives in the
[phase 3 record](DESIGN-2972-3-compensation.md#4-reverse-brainstorm),
because `precondition` and `agent_tool_effect` ship there. R19 also applies
in phase 3, where a token first exists. The phase 3 record cites it.

## 5. Design

### 5.1 AgentTask fields and child_task

Phase 1 adds these wire fields: `ModelTurnRequest.rev`, `ModelTurn.classes`
and `ToolCallRequest.rev`. It also adds `ToolOutcome.class`, `residue` and
`irreversible`, and the `AgentTask` and `AgentProfile` fields. It adds the
phase 1 `AgentState` fields and `AgentReport.reversibility`. The
[hub wire table](DESIGN-2972.md#13-wire-shapes) gives each shape and its
reader.

`AgentTask` sits near the `large_futures` threshold (`types.rs:52-54`), so
the waiver list is boxed. `AgentTask.waivers` is `Box<[Waiver]>`, skipped
when empty (#2981). `child_task` names every `AgentTask` field
(`workflow.rs:3708-3779`), so each new field goes there.

`child_task` copies `attended`, `reversibility` and `waivers` only when the
effective mode is not `Off`. Otherwise it writes the defaults. It copies
`waivers` unfiltered. The matcher
compares the input of a fan-out child workflow
(`crates/autumn-harvest/src/replay/tests.rs:1506-1524`). So a run with no
opt-in keeps the old child input bytes.

[M9 in the hub](DESIGN-2972.md#04-conflicts-resolved-against-the-code) states the same rule for
`ToolCallRequest.approval`, `AgentTask.attended` and `AgentTask.waivers`.

### 5.2 Sources of attended and waivers

The [hub policy table](DESIGN-2972.md#14-policy-table) and its modifiers say
what `attended` and a waiver lower. This section says where each one comes
from.

`attended` is a positive signal. `segment_task` sets it for
`Mode::Attended` (`agent/mod.rs:1069-1078`) only when the profile opts in to
a mode other than `Off`. An app can set it with `AgentTask::attended()`. A
follow-up segment clears it (`workflow.rs:688`). Inline children inherit it.
A run with no opt-in therefore records the old `AgentTask` bytes.

Waivers come only from an operator, through `AgentProfile.waivers` or the
app's `AgentTask`. Inline children get the parent waivers, filtered by the
child mandate's tools. Durable peers get none.

The waiver rules of #2981:

- `drive` filters waivers once per segment by its source
  (`woken ? Followup : source`, `workflow.rs:705-710`), only when the
  effective mode is not `Off`. The result goes in `RevTurn.waivers`.
- Inline children inherit the segment source and filter by the child
  mandate's tools.
- A sender never forwards a waiver to a durable peer. A receiver applies
  its own profile waivers in a `peer` segment only when `sources` holds
  `peer`.
- No switch seeds a waiver. `allow_actions` (`agent/mod.rs:343`,
  `followup.rs:49`, `heartbeat.rs:82`) and `unattended_memory_writes`
  (`types.rs:189`) each lift a Deny layer.
- `SetHeartbeat` reaches `allow_actions` (`agent/mod.rs:309`), so a seed
  would be a signal path to a waiver.
- A standalone `agent_heartbeat` tick carries no waivers.
- `agent_loop` and `agent_heartbeat` are generic starts (`reserved.rs:75`).
  So the model-turn activity honours a task waiver only when the harness
  holds an equal one, from a registered profile or an app-level list.
- That last rule is the recommended rule. If #3001 does not adopt it, a
  decision child opens before phase 2 allows `Enforce`.

### 5.3 Unit state, the fan-out bound and the follow-up seed

The [hub units section](DESIGN-2972.md#15-units-and-the-pivot-rule) defines a unit, the
roles, violations and the phase machine. This section holds the state that
phase 1 adds.

**Unit state** is a new `Tree` field:

```rust
pub struct UnitState { seq: u32, phase: Phase /* Open | Committed | Breached */,
                       shared_steps: u32, violations: u32 }
```

`Tree` also gains `demoted: BTreeMap<String, Demotion>`, keyed by the tool
key of a waiver (#2983). It also gains a cumulative violation count and
`rev: RevCounters` (#2982). Inline children count in `rev`. Fan-out child
reports merge through `Progress.delegated_rev`. A durable agent carries
them in `AgentState.demoted`, `AgentState.violations` and
`AgentState.reversibility`. They cross units, ops
and continue-as-new. So a tool that lied about its class stays demoted
after an approval or at the next heartbeat. Only an operator action, or a
new tool definition digest, clears a demotion.

- Inline children share the `Tree`, so each child call is a step of the
  parent unit.
- Under `Enforce`, `run_round` passes a fan-out bound of 1 to `round_plan`.
  Each delegation then runs inline, with no new `SerialReason`. Under
  `Shadow` the parent counts each sibling as one opaque step: P, unless the
  sibling mandate is read-only.
- At a booking, `run_segment_as` writes
  `AgentState.followup_unit = Some(UnitSeed { seq, phase: SeedPhase })`. An op end
  freezes the registry, so the seed is `Committed` after any shared step.
  `Breached` stays `Breached`.
- A `FollowupDue` op with mode not `Off` and no seed starts `Committed`.
- A seed phase that is unknown, outside the op's vocab or missing reads as
  `Breached`. A missing seed reads as `Committed`. The op reads the seed
  after the value patches (#2983).

### 5.4 Durable peers

- An Ask is one opaque step. Its role is P unless the outbound mandate is
  read-only. The receiver enforces `read_only` (`agent/mod.rs:2550-2552`,
  `harness.rs:1639-1641`).
- Today the receiver refuses only `effect() >= Write` under `read_only`, so
  an `Internal` tool such as the memory tool still runs
  (`policy.rs:106-108`). Phase 1 makes a receiver under a read-only mandate
  also refuse each `Internal` tool that is not Local by the
  [hub roles table](DESIGN-2972.md#15-units-and-the-pivot-rule).
- The caller counts a read-only Ask as Local only under `Enforce`. The
  drain precondition of `Enforce` then guarantees a receiver with that
  refusal. Otherwise the Ask is P.
- `decide()` computes the role from `delegate_args` before dispatch. After
  an `Edit` it computes the role again.
- The P counts when the send succeeds (`workflow.rs:3406`), not when a
  reply arrives.
- The design adds no `PeerEnvelope`, `PeerReply` or `Mandate` field.

### 5.5 Speculative runs

A run is speculative when `task.draw` or `task.probe` is set. Children
inherit both (`workflow.rs:3763-3769`). Under `Enforce` a speculative run
dispatches only:

- a call whose scope is `ReadOnly` from a trusted source, compiled in or
  pinned by an operator;
- a `HarnessVerified` `Clean` call that the harness discards, such as a
  probe's workspace (`harness.rs:1664`) and the workflow's own
  `save_progress` notes.

An app tool with `uses_workspace()` that declares `Clean` has no
`HarnessVerified` basis (the
[hub two-axes section](DESIGN-2972.md#11-two-axes-and-the-call-class)). So a draw or a probe
refuses it.

The rule binds in three places:

- the activity, through `rev.speculative`;
- the workflow dispatch of its own tools;
- the strict clamps that old workers already enforce
  (`sampling/draws.rs:279-295`, `eval/probe.rs:336-359`).

Under `Shadow` the workflow only records the refusals. So under `Enforce` a
speculative run never makes an `Unknown` outcome or a pending entry.

## 6. Replay and upgrade

Phase 1 allows `Shadow` only. The harness refuses an `Enforce` ceiling until
phase 2 ships, because outcome kinds first exist there.

- Phase 1 adds the `agent_reversibility` patch. It gates the mode side
  effect, the gate, unit state and the fan-out bound.
- Each new enum value gets its own `agent_reversibility_value_<name>` patch.
  `vocab` is 1 plus the number that pass.
- A task with no opt-in asks nothing, so it records no marker.
- An opted-in task records the `agent_reversibility` marker even under a
  ceiling of `Off`. So an app sets the opt-in only after the workers of the
  previous release drain.
- Raising the ceiling to `Shadow` also needs that drain.

The [hub mode section](DESIGN-2972.md#21-mode) holds the five steps
that read the mode, and the behaviour of each mode. The
[hub patch ids](DESIGN-2972.md#22-patch-ids) list every patch and its
phase. The [hub drain precondition](DESIGN-2972.md#23-drain-precondition-and-old-workers) lists
what each old worker drops, and why the drop fails safe.

## 7. Verus proof targets

The proofs go in `formal/verus/src/agent_reversibility.rs`. The kernel
lives in `crates/autumn-harvest-agent/src/reversibility/kernel.rs`. The
[hub Verus section](DESIGN-2972.md#4-verus-proof-targets) states the contract
regeneration and indexes every target.

| # | Target | Phase |
|---|---|---|
| V7 | An emitted class is inside the vocab and at least the true class. | 1 |
| V8 | A missing or dropped seed gives `Committed`. An op end with `shared_steps > 0` gives at least `Committed`. | 1 |
| V9 | A durable-peer Ask with a mandate that is not read-only moves `Open` to `Committed`. A read-only Ask is Local only under `Enforce`. An `Internal` call that is not confined and not `HarnessVerified` is never Local. | 1 |
| V10 | A speculative run dispatches only trusted `ReadOnly` calls or discarded `HarnessVerified` `Clean` calls. The activity refuses an app workspace tool that declares `Clean`. | 1 |

## 8. Acceptance criteria

- Under `Enforce`, a second pivot in one unit parks with a boundary reason.
  Its approval opens the next unit.
- A follow-up after a pivot starts `Committed`, also across
  continue-as-new and with a dropped seed.
- Under `Enforce`, a draw or a probe never dispatches a call that it cannot
  discard.

Phase 1 allows `Shadow` only. So the criteria that name `Enforce` are
checked when phase 2 allows `Enforce`. The
[hub acceptance criteria](DESIGN-2972.md#5-acceptance-criteria) hold the shared
rows, such as byte-identical histories for a run with no opt-in.

## 9. Tests

A phase 1 row that names `Enforce` lands in phase 2, when the ceiling first
allows `Enforce` (the [hub mode section](DESIGN-2972.md#21-mode)).

| File | Case | Phase |
|---|---|---|
| `crates/autumn-harvest-agent/tests/agent_reversibility.rs` | All twelve cells and each `Strictest` layering, recorded under `Shadow` and enforced under `Enforce`. An app `by_name` Allow does not lower a table Ask. | 1 |
| same | Attended `(Write, Residue)` is Allow, unattended is Ask. Attended `(Write, Irreversible)` stays Ask. An operator Deny stays Deny when attended and waived. | 1 |
| same | Email, Slack post, email in one attended run under `Enforce`: the second email parks with a boundary reason. Approval starts unit 2. | 1 |
| same | An app tool declares `retriable()` on an `Irreversible` `External` call, and an operator waives its cell. After a pivot, its call still asks, because it counts as P. | 1 |
| same | A memory write after a C step commits the unit. The workflow refuses a later suffix undo of the C step with `unit_committed`. | 1 |
| same | A parent pivot, then a child's `External` write, gives an Ask. | 1 |
| same | A violation by an `FnTool` that declares `Residue` and returns no token moves the unit to `Committed` and demotes the tool. A second moves it to `Breached`. The demotion holds after an approval, at the next heartbeat op and across continue-as-new. This case covers the demotion clause of V6 of the [phase 0 record](DESIGN-2972-0-types.md#7-verus-proof-targets). | 1, 3 |
| same | A turn with no `classes`: `Enforce` denies with "call the tool again", `Shadow` records it as unclassified. | 1 |
| same | A run with no opt-in replays byte-identically. An in-flight run that crosses the deploy stays `Off`. A run's vocab stays fixed. | 1 |
| same | A history from before the patch, with an approved call and a durable fan-out, replays under `for_replay_strict`. | 1, 2 |
| same | Two heartbeat ticks, each sending one waived email, both pass. Without the waiver each parks with a notice. | 1 |
| same | A waiver with `sources: [heartbeat]` lowers a tick's cell and not a run's. | 1 |
| same | An expired waiver does not lower a cell. The clock is injected. | 1 |
| same | A call whose class is `Unknown` asks despite a top-cell waiver. | 1 |
| `crates/autumn-harvest-agent/tests/fan_out.rs` | Under `Enforce` two delegations run serially with no `SerialReason`, and the second pivot asks. Under `Shadow` they run as child workflows and count two opaque P. | 1 |
| `crates/autumn-harvest-agent/tests/durable_peers.rs` | An Ask to a peer that is not read-only commits the unit at the send, also when the reply times out. Under `Enforce`, a read-only Ask stays Local, and the receiver refuses the memory tool. A post-pivot Ask parks before the send. | 1 |
| `crates/autumn-harvest-agent/tests/durable_agent.rs` | Op A sends and books a follow-up; op B runs; the follow-up starts `Committed`. With `max_ops_per_run = 1` the seed crosses continue-as-new. A state without the seed starts the follow-up `Committed`. | 1 |
| `crates/autumn-harvest-agent/tests/draws.rs` | Under `Enforce` the activity denies a `draw_effects = {write}` draw with an irreversible tool. A default draw still reads. A probe with a microVM sandbox discards its files. The activity denies a probe with an app `Internal` tool. A probe and a draw refuse an app tool with `uses_workspace()` that declares `Clean`. | 1 |

Phase 1 owns the rows marked `1, 3` and `1, 2`. The
[phase 2 record](DESIGN-2972-2-unknown-outcome.md) holds the
row for an opted-in run under a ceiling of `Off`.

## 10. Gate and what it ships

- Ships: `ModelTurn.classes`, the table layer and the activity re-check.
- Ships: the mode, its patch and the vocab.
- Ships: unit state, the phase machine, the follow-up seed and durable-peer
  roles.
- Ships: waivers, `attended`, the fan-out bound and the speculative rule.
- Ships: the counters of the [hub wire shapes](DESIGN-2972.md#13-wire-shapes)
  in `Tree.rev`, `AgentReport.reversibility` and `AgentState.reversibility`,
  and a guide section in `docs/agent-adapter.md`.
- The counters count calls per (scope, declared class, basis), with the
  attended subset. A later phase can then recompute the table load under
  its own rules.
- Ships: the `harvest.agent.reversibility.*` metrics, emitted once per
  segment tree end and gated by `durable_replay_suppresses`.
- Allows: `Shadow` only. The harness refuses an `Enforce` ceiling.
- Gate: V7 to V10 and the `Shadow` rows of phase 1 in
  [section 9](#9-tests).
- Risk retired: shadow data measures the approval load before any behaviour
  change.

Phase 1 also passes the audits of the
[hub phased plan](DESIGN-2972.md#61-audits-every-phase-passes).

## 11. Open questions

The hub keeps the numbers of the open questions. This record owns these
four. Questions 20 and 21 are closed.

**17.** Fan-out under `Enforce` gives up parallelism. A sealed child unit
could restore it.

**18.** A unit carried in a new `Mandate` key would let a read-write peer
count as C.

**20.** Closed by #2981. The [hub wire shapes](DESIGN-2972.md#13-wire-shapes)
hold each field, its type, its serde rule, its catch-all and the reason:

- one waiver per exact cell;
- `kind` is `native` or `mcp`, with an inert `Unknown`;
- `tool`, `server` and `entry_digest` are required strings;
- `scope` is a strict `ToolEffect`;
- `class` is a `Reversibility` whose `Unknown` is inert;
- `sources` is a required set and needs at least one element; an unknown
  element is inert;
- `expires_at` is a required key, `null` means never, RFC 3339, read on the
  activity clock;
- the outer lists default and are skipped when empty;
- no `RevMode` filter;
- no seeds;
- `GATE_KEYS`;
- `ModelTurn.waived` feeds question 21.

**21.** Closed by #2982. The [hub wire shapes](DESIGN-2972.md#13-wire-shapes)
name each field, the per-call bound, the content of
`AgentState.reversibility` and each metric with its labels and emit point.
