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
| R11 | An old activity worker drops `rev` under `Enforce`. | The outcome has no class, so it lands `Unknown` ([section 5.3](#53-unit-state-the-fan-out-bound-and-the-follow-up-seed)). A shared call counts as P, a Local call stays Local, and a `HarnessVerified` C keeps C. A call with bound R breaks its bound and moves the unit to `Breached`. A call with bound P commits the unit, so the next shared step asks. | 1 |
| R13 | A new enum value reaches an older replayer. | The activity emits only values inside the recorded vocab. A catch-all fails the workflow task. | 1 |
| R14 | A run in flight at deploy starts tracking mid-run. | The workflow reads the mode only at run start or op start, behind a signal probe and a patch. | 1 |
| R15 | The model books a follow-up to get a fresh pivot budget. | The follow-up inherits a seed that is `Committed` after any shared step. | 1 |
| R16 | An old worker drops the follow-up seed. | A follow-up with no seed starts `Committed`. | 1 |
| R17 | N parallel children each send an email. | Under `Enforce` the fan-out bound is 1. The children run inline on the shared `Tree`. | 1 |
| R18 | A durable peer pivots, and no reply comes. | The caller counts P when the send succeeds (`workflow.rs:3411-3422`). | 1 |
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

As built (#3001):

- #3001 adopts the recommended rule. The activity keeps only the task
  waivers that the harness holds: from `AgentHarness::waiver` or from a
  profile of `AgentHarness::agent`. `AgentHarness::waiver` refuses a
  waiver with no source and one of an unknown kind. A profile has no
  fallible registration yet, so its inert waiver stays inert.
- `drive` sets `attended` and the waivers of each segment only when the
  mode is not `Off`. A woken segment is not attended. It keeps the waivers
  whose sources hold `followup`.
- `open_op` does the same for a durable op. An op from a message is
  attended. The op takes the profile waivers of its own source.
- A model turn sends the segment waivers for a tool of the run mandate.
  `child_task` copies them unfiltered, so an inline child filters by its
  own mandate at its turns.
- A fan-out child is its own `agent_loop` run, so its `drive` filters the
  copied waivers by `run`. That drops a parent waiver that holds only
  `heartbeat` or `followup`, which only raises a cell.
- The activity matches a `native` waiver on the exact tool name and gated
  cell of a registered tool. An `mcp` waiver matches nothing before
  phase 4. The activity records an index in `ModelTurn.waived` only when the
  waiver changes term 1 from Ask to Allow.
- A waiver never lowers a call that the workflow runs itself. The activity
  skips the stand-in, and `read_turn` ignores an index there.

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
after an approval or at the next heartbeat. Only an operator clear ends
a demotion (#2996). A native tool has no definition digest, so its key is
its name. An imported tool's key holds its `entry_digest`. A server drift
gives a new key with no manifest pin, so it gates at the top cell. An
operator re-pin gives a new key, and the old entry stays inert until a
clear names it.

- Inline children share the `Tree`, so each child call is a step of the
  parent unit.
- Under `Enforce`, `run_round` passes a fan-out bound of 1 to `round_plan`.
  Each delegation then runs inline, with no new `SerialReason`. Under
  `Shadow` the parent counts each sibling as one opaque step: P. A
  read-only sibling also runs app `ReadOnly` tools, which are not Local,
  and its own mode is not `Enforce` (#2994).
- At a booking, `run_segment_as` writes
  `AgentState.followup_unit = Some(UnitSeed { seq, phase: SeedPhase })`. An op end
  freezes the registry, so the seed is `Committed` after any shared step.
  `Breached` stays `Breached`.
- A `FollowupDue` op with mode not `Off` and no seed starts `Committed`.
- A seed phase that is unknown, outside the op's vocab or missing reads as
  `Breached`. A missing seed reads as `Committed`. The op reads the seed
  after the value patches (#2983).

**The outcome role before `OutcomeKind` (#2995).** Phase 1 sets and reads
no `ToolOutcome.kind`. The workflow derives the landing of a call from the
path that the call took and from its outcome. It then folds the call as
one step of the [V5 model](DESIGN-2972-0-types.md#7-verus-proof-targets).
The fold needs the path, because a workflow refusal and a tool error look
the same on the wire: `is_error` is true and `class` is `None`.

| Path of the call | Landing |
|---|---|
| The workflow did not dispatch it: a policy Deny, a reject, an unreadable or timed-out approval, an interrupted approval wait, a round placeholder, a refused peer send | `Nothing` |
| The call ended on an authorization ask: an outcome with `authorization`, a refused connect, an interrupted connect wait | `Nothing` |
| An interrupt won the race against the started call | `Unknown` |
| It ran, `is_error` is false, and `class` is set | `Effect` |
| It ran, and `is_error` is true | `Unknown` |
| It ran, and `class` is `None` (R11) | `Unknown` |

- `bound` is the role that the gate read. `exec` is the role of
  `outcome.class`, or `bound` when the class is `None`. `token` is false
  until phase 3.
- `verified` reads the basis of the latest class: `outcome.class` when set,
  else the bound class. The class given to `violated` is that class,
  clamped by the same `verified`. `undo` is `token || verified`.
- `violated` takes the answer of `outcome_role` as the actual role. A
  `Nothing` landing breaks its bound only when unapproved. So V5 and V6
  hold with no new proof.
- The fold lives in a crate-private module outside `kernel.rs`, so it owes
  no Verus copy. It calls the proved kernel unchanged.
- `Unknown` is P for a shared call. A Local bound stays Local. A
  `HarnessVerified` C keeps C.
- `Unknown` and not `Effect` at the role of a missing class: `Effect` means
  that the harness read the execution class. P on `Effect` would also blame
  a Local or verified C tool for a dropped field.
- An error is `Unknown`. `is_error` holds for a refusal and for a failure
  after the effect, such as a timeout or a failed workspace save. Phase 1
  cannot tell them apart. `Nothing` would let a second pivot through. The
  rule equals the drain rule of the
  [hub](DESIGN-2972.md#23-drain-precondition-and-old-workers).
- A tool asks for an authorization before it acts, so an ask changes
  nothing. Phase 2 maps `AwaitingAuthorization` to the same `Nothing`.
- A workflow-run tool takes its `WorkflowRun::class` as its bound and its
  outcome class. A durable `delegate` folds once, at the send of
  [section 5.4](#54-durable-peers). Its later reply folds as not run. A
  fan-out sibling folds as an opaque step. An activity failure fails the
  run, so nothing folds.
- The tool-call activity sets `class` on each outcome after it resolves the
  tool, a refusal and an error included. `unclassified_outcomes` counts
  each ran outcome with no class. A mandate refusal and an unknown-tool
  refusal come before the tool resolves, so they also count there. They
  land `Unknown` either way, so no role changes. Phase 1 fills no
  `UnknownCounts`.
- Each violation still demotes the tool. Errors of a trusted R built-in can
  therefore demote under `Shadow`. Phase 1 counts are an upper bound of the
  phase 2 load.
- In a phase 1 `Enforce` unit test, the activity refusal of a class above
  the bound records the live class. So it counts as a violation. That is
  stricter, never laxer. #3022 gives that refusal `NoEffect`.
- The phase 1 binary never asks the `agent_reversibility_unknown` patch. A
  run or op without its marker keeps this mapping to its end, and its mode
  is `Shadow` or `Off`.
- With the marker, #3022 reads the recorded kind. `NoEffect` and
  `AwaitingAuthorization` give `Nothing`. `Effect` with a class gives
  `Effect`, and `Effect` with no class gives `Unknown`. `Unknown` gives
  `Unknown`. `Other` takes the M7 contained panic.
- An outcome with no kind keeps this mapping in every mode. No recorded
  outcome is mapped again. Unit state, the seed, `demoted` and `violations`
  cross as stored values.

```rust
// crates/autumn-harvest-agent/src/reversibility/landing.rs, pub(crate), no serde
pub(crate) enum Reached<'a> { NotRun, Asked, Interrupted, Ran(&'a ToolOutcome) }
pub(crate) fn landed_v1(reached: &Reached<'_>) -> Landed;
pub(crate) fn fold_v1(bound: Option<&CallClass>, reached: &Reached<'_>,
                      unapproved: bool) -> (Option<Role>, bool);
// #3022 adds Tree.kinds (the patch answer, never serialized) and a landed()
// that matches outcome.kind when kinds is true and calls landed_v1 otherwise.
```

As built (#3002):

- `Tree.unit` holds `UnitState { seq, phase, shared_steps, violations,
  shadow }` in `reversibility/pivot.rs`. `shadow` holds under each mode
  but `Enforce`. Then the run treats a pivot-rule Ask as approved.
- `drive()` and each durable op open the first unit and count it in
  `units`. #3004 makes a `FollowupDue` op continue the unit that booked
  it.
- `gate_turn` returns the `Bound` of each call: the class that the gate
  read and the table term after the modifiers. A workflow-run tool takes
  its `WorkflowRun::class`. A call of a turn with no classes has no class,
  so its role is P.
- `decide()` and `gated_call` start a step when the decision lets the
  call run. A pivot-rule Ask counts in `pivot_asks` only when the table
  term and the recorded decision allow. An approval of the Ask opens unit
  `seq + 1` at `opened(role)`, and so does `Shadow`.
- `run_tool` returns the path of the call. `reversibility/landing.rs`
  maps it with `landed_v1` and folds it with `fold_v1`. A workflow-run
  tool takes the path `Own`, which lands `Effect` at its bound, or
  `Unknown` on an error. The workflow skips the fold of a call that did
  not run, because that fold changes nothing.
- The phase moves by the kernel `settle`. A violation raises it and adds
  to the unit count and to `Tree.rev.violations`. #3005 owns the demotion,
  the cumulative count and `AgentState.violations`.
- Under `Enforce` a call that runs past a pivot-rule Ask with no approval
  breaks its bound. #3003 parks it instead. A fan-out sibling, a durable
  `delegate` and a `sweep` fold at their workflow class until #3006,
  #3007 and #3008 refine them.

As built (#3003):

- `kernel::boundary(phase, role, approved)` is the boundary decision. It
  holds exactly when a person approved and `pivot_gate` asks. Verus
  proves it, and that a Local call or an `Open` unit has no boundary.
- `decide()` passes each recorded decision through `park` first. Under
  `Enforce` a pivot-rule Ask turns an Allow into `RequireApproval` with
  the `boundary_text` of `reversibility/pivot.rs`. The text leads the
  reason of an app Ask, so the reason cut keeps it. A Deny stays.
- The text reads "point of no return: approving ends unit 1, and its 2
  earlier steps can no longer be undone". In `Breached` it also says that
  the unit broke its bound. The count is `shared_steps`.
- `ParkedCall` gains no field. The text goes in `reason`, so an old
  notice input decodes and keeps its bytes.
- `park` counts the Ask in `pivot_asks` when the table and the app layers
  allow. `approved_call` serves `Approve` and `Edit`, and opens unit
  `seq + 1` through `UnitState::dispatch`. It adds no second count.
- An `Edit` keeps the bound of the unedited call. For a harness tool the
  class follows the tool name, which an `Edit` cannot change. #3007
  reads the bound of an edited durable `delegate` again.
- A fan-out plan still reads the recorded decision. Under `Enforce` #3006
  passes a fan-out bound of 1, so each delegation reaches `park`.

As built (#3004):

- `segment_tree` reads who started the op. A message, a peer message and
  a tick open a fresh unit with `UnitState::first`. A follow-up continues
  its seed with `UnitState::resume` and counts no unit.
- A `FollowupDue` op takes `AgentState.followup_unit` before it opens.
  An op that is `Off` reads no seed. The seed phase reads by the vocab of
  the op, so a value that the op cannot read starts `Breached`.
- The kernel function `frozen` gives the seed phase at an op end, and
  `resumed` gives the start phase. A missing seed is `Committed`. Verus
  proves V8 with `theorem_a_followup_after_a_pivot_starts_committed`.
- `run_segment_as` takes the seed from the tree before the fold, and
  writes it only at a booking. A booking of an op that is `Off` clears an
  older seed, which only makes a later follow-up stricter.
- A resumed unit starts with no shared steps and no violations. So the
  boundary text of a parked follow-up counts only the steps of its own
  op.
- A steer joins the running segment, so it opens no unit. An interrupt
  ends the op before a booking, so no follow-up continues its unit. The
  interrupted call lands `Unknown` at #3002, which is P for a shared call.

**Clearing a demotion (#2996).** A new answer kind clears one demotion. It
is not a `Control` op and not a profile key.

- `tool_demotion:` is a reserved prefix. `AnswerKind::Demotion` serves it
  on the answer routes of
  [hub section 1.6](DESIGN-2972.md#16-reserved-signal-namespaces), under the
  answer grant. The workflow drains the one name `tool_demotion:clear`.
- A `Control` op does not clear. Any `mutate` caller can send one on the
  generic `harvest.entity.op` route. So can a model behind an app tool that
  holds a `mutate` client. The phase 2 record rejects a control op for
  `AgentState.unresolved` for the same reason.
- A durable work op drains the name after the mode read of hub 2.1 and
  before it builds `Tree`. So the gate of that op already sees the cleared
  map. The drain claims recorded signals and adds no command, so it needs
  no new patch.
- It drains only when the effective mode is not `Off`. A clear sent under
  `Off` waits, and continue-as-new carries it. An `agent_loop` run does not
  drain, because its `Tree.demoted` lives only for the run.
- A target names one exact key, built by `native_key` or `mcp_key`. There
  is no wildcard and no clear-all target. A CLI `--all` sends one checked
  clear for each entry that it read.
- A clear applies only when its `violations` equals the entry's count. So
  a clear sent for an old demotion cannot erase a fresh violation. The
  check exists from version 1, because a narrowing field added later would
  fail open on older workers.
- A clear keeps the entry and sets `Demotion.cleared` to its count. The
  tool is demoted while `violations` is above `cleared`. So the count never
  goes back. Without this, a new violation after a clear would restart the
  count at 1, and a second clear that read the old count would erase it. A
  clear of a saturated count is refused, because a later violation could
  not raise it. A worker that drops `cleared` reads the entry as demoted,
  so it fails closed.
- A clear never adds an entry. It keeps `AgentState.violations`, the unit
  phase, `followup_unit`, `unresolved` and every counter except
  `demotions_cleared`.
- An unknown target, a missing key, a stale count or an undecodable payload
  clears nothing. It sets `last_error`, so `describe` shows it. It counts
  no failed op, because the op still runs. A peer reply reports an error
  only when `failures` grows, so the sender of a completed op reads no
  clear refusal.
- No `Control` arm, overlay, refine decision, `PeerMessage` or model turn
  changes `demoted`. `GATE_KEYS` already refuses `waivers`, `attended` and
  `reversibility` in overlays and refine. A model cannot send a reserved
  name.
- A delete starts a new incarnation (`entity.rs:609-620`). That is a
  `mutate` power under the scope of hub 1.6, not a clear.
- The route stamps `cleared_by` from the audit actor and overwrites any
  client value. It writes the `workflow.agent_answer` audit row. The signal
  event keeps the payload.
- `RevCounters.demotions_cleared` counts each clear, and the events metric
  takes the `kind` value `demotion_cleared`. `durable_replay_suppresses`
  gates the emit.
- A clear applies at the next work op. An idle agent waits on
  `harvest.entity.op` only, so `describe` shows the entry until then.
- A native tool gets no definition digest. A digest of the declaration
  cannot see the code that lied, and an edit of the description alone
  would clear the demotion. A digest added to the key later would orphan
  every stored entry. Native drift detection, if wanted, becomes a new
  `Demotion` field, which an older reader drops while it keeps the entry.
- #3005 decides whether a waiver on a demoted key lowers its cell. This
  record recommends that it matches nothing. Otherwise a standing top-cell
  waiver cancels the demotion without a clear.

```rust
pub const TOOL_DEMOTION_PREFIX: &str = "tool_demotion:";
pub const SIGNAL_DEMOTION_CLEAR: &str = "tool_demotion:clear";
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DemotionClear {
    pub target: ClearTarget,
    #[serde(default, skip_serializing_if = "Option::is_none")] pub cleared_by: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")] pub reason: Option<String>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
#[non_exhaustive]
pub enum ClearTarget {
    Native { tool: String, violations: u32 },
    Mcp { server: String, tool: String, entry_digest: String, violations: u32 },
    #[serde(other)] Unknown,
}
impl ClearTarget { pub fn tool_key(&self) -> Option<String>; } // native_key / mcp_key
pub fn apply_clear(demoted: &mut BTreeMap<String, Demotion>, t: &ClearTarget) -> bool;
```

The route refuses `Unknown` or an undecodable payload with
`400 undecodable_answer`. In the workflow, either one clears nothing and
sets `last_error`. One strict type serves both sides.

As built (#3005):

- `landing::fold_v1` also raises the phase when the live outcome class
  exceeds the bound by `kernel::exceeds`. So the activity record of a
  `Shadow` call above its bound counts as a violation.
- `Tree` holds `demoted` and `violations`. `UnitStep::finish` counts a
  violation once in the unit and in total, and demotes the key of the
  tool. A segment of an op that is not `Off` reads both from
  `AgentState` and writes them back at the fold.
- The gate reads a demoted tool at `demoted_class`, which is
  `(External, Irreversible)` with the basis `Declared`. A waiver on a
  demoted key matches nothing. A demotion applies from the next round,
  because the calls of one turn keep the bound of the round start.
- The demotion changes only the table term. The receiver rule reads the
  scope before the demotion, with the role P. The unclassified Deny reads
  the recorded class, so a demoted call of a turn with no classes is
  denied too. An `Edit` of a demoted `delegate` keeps the demoted bound,
  and the receiver rule reads the edited class. So a demotion only raises
  a gate.
- An app tool is P, so its first violation goes from `Open` to
  `Breached`. A tool under a C bound goes to `Committed` first. A lib test
  covers that path.
- The record says that continue-as-new carries a clear sent under `Off`.
  It does not: a signal that a run has read is not passed to the next run.
  So each op drains `tool_demotion:clear` into `AgentState.pending_clears`,
  whatever its mode. Only an op that is not `Off` applies them, at its
  open. The list crosses continue-as-new in the state.
- `apply_clear` returns `Result<(), ClearRefused>`, not `bool`, so the
  `last_error` text names the reason. `apply_clear_payload` decodes the
  raw payload.
- The route pair serves both backends. The plugin decode stamps
  `cleared_by` and refuses `Unknown`. The Vantage answer form has a
  "Clear demotion" button. `harvest agents demotion clear` reads the state
  and sends one checked clear for each named entry. `--tool`, `--mcp` and
  `--all` exclude each other.
- A fan-out child starts with an empty map, and its violations do not
  reach the parent map. #3006 owns the fan-out bound.
- The `demotion_cleared` value of the events metric belongs to #3009.

As built (#3006):

- The kernel function `fan_out_bound(mode, bound)` gives the bound that
  `run_round` passes to `round_plan`. It is at most 1 under `Enforce` and
  under a recorded `Unknown` mode, and the task bound under `Off` and
  `Shadow`. It reads `Tree.mode`, which is the recorded mode, or `Off`
  before the patch. So a run with no opt-in plans each round as before.
- Under `Enforce` the plan gives each call `Step::Skip`. Each delegation
  runs inline through `decide`, so `park` sees it and each child call.
  No `SerialReason` is written.
- Under `Shadow` the siblings still run as concurrent child runs. Before
  the spawn, `fan_out` counts each sibling that starts with
  `UnitState::opaque`, in input order. A refused sibling did not run, so
  it is no step.
- An opaque step is P, also for a read-only mandate, as #2994 decided.
  It counts `opaque_steps`. A pivot-rule Ask counts `pivot_asks` when the
  table term of the `delegate` call allows. Under `Shadow` that Ask opens
  the next unit. The step then settles as P.
- A sibling reports its own counters, which merge through
  `Progress.delegated_rev`. Its demotions and its unit stay in its own
  run.

### 5.4 Durable peers

The decision of #2994 sets the roles and the receiver rule below.

- An Ask is one opaque step. Its role is P in every mode, also with a
  read-only outbound mandate. The caller cannot see the mode of the
  receiver, because the design adds no `Mandate` key. A read-only receiver
  also runs app `ReadOnly` tools, and those tools are not Local.
  [Question 18](#11-open-questions) owns any recorded fact that could
  change this.
- The receiver signal is the `read_only` flag of `task.mandate`
  (`agent/mod.rs:2580-2585`, `2862-2866`). `accept` keeps an inbound
  `read_only` (`mesh.rs:724`), and child tasks carry it. `task.read_only`
  is not the signal, because heartbeats and follow-ups also set it
  (`agent/mod.rs:1106`).
- The signal also matches a profile whose own mandate is read-only, in any
  segment. That run is already read-only, so the rule is stricter there,
  never wider. It misses a peer that is read-only only through its
  profile. V9 does not depend on that case, because every Ask is P.
- Today a read-only run refuses only `effect() >= Write`
  (`harness.rs:1634-1638`, `policy.rs:107-117`). A peer segment is
  unattended, so it gets no memory tool (`types.rs:624-626`). An app
  `Internal` tool still runs.
- The receiver rule follows the recorded mode of the receiver op. Under
  `Enforce`, `decide()` denies each call whose recorded scope is
  `Internal` and whose role is not Local by the
  [hub roles table](DESIGN-2972.md#15-units-and-the-pivot-rule). The text
  is "this run may only read data".
- `decide()` checks before it acts on the recorded decision. So no waiver,
  no `attended` and no app Allow lowers the Deny, and a `RequireApproval`
  decision does not park the call and then run it.
- The scope is the recorded `CallClass.scope` before the `ReadOnly` fold,
  which would refuse every app read. A call with no recorded class has role
  P, so `Enforce` refuses it. Under `Shadow` such a call counts in
  `unclassified_turns`.
- Under `Shadow` the rule counts `receiver_refusals` and changes nothing.
  It counts only when term 1 and the speculative rule did not refuse.
  Under `Off`, or with no opt-in, it computes nothing, so the run records
  the same bytes. Hub section 5 therefore needs no change.
- It applies to workflow-run tools too. Under its own `Enforce`, a
  read-only receiver cannot forward a durable Ask, because that Ask is P.
  Inline delegation still works.
- The rule is not a rule of every run, and not of a ceiling above `Off`.
  The first breaks the byte-identical criterion. The ceiling is worker
  configuration, not a recorded fact.
- The tool-call activity gets no new field. A call that `decide()` denies
  is never dispatched. The scope re-check and the bound re-check catch a
  tool that changed between the decision and the call.
- A confined call records a `Clean` bound. An unconfined twin of the same
  name is `Declared`, so the clamp raises its live class to `Irreversible`.
  The bound re-check compares that clamped class.
- A unit test pins that each `HarnessVerified` built-in declares `Clean`.
  A verified `Irreversible` Local call would keep its bound on a worker
  that lost the basis, so such a built-in reopens this decision.
- `Write` and `External` stay refused in every read-only run, as today.
- `decide()` computes the role from `delegate_args` before dispatch. After
  an `Edit` it computes the role again.
- The P counts when the send succeeds (`workflow.rs:3411-3422`), not when
  a reply arrives.
- The design adds no `PeerEnvelope`, `PeerReply` or `Mandate` field.

The predicate is a pure kernel function with a Verus copy. `scope` is the
recorded scope before the `ReadOnly` fold, and `role` is `role_of(class)`.

```rust
pub const fn receiver_refuses(read_only_mandate: bool, scope: ToolEffect, role: Role) -> bool {
    read_only_mandate && matches!(scope, ToolEffect::Internal) && !matches!(role, Role::Local)
}
// decide(), before the match on the recorded decision:
// refused = receiver_refuses(task.mandate.as_ref().is_some_and(|m| m.read_only),
//                            class.scope, role_of(Some(class)))
```

The durable `delegate` row of #2991 changes with this decision. Its row in
`WorkflowRun::class` is `Irreversible` and not Local in every case, and
`HARNESS_VERIFIED` drops its entry, from 8 entries to 7. `Case.read_only_mandate` stays for
question 18. The phase 1 changelog fragment states the change.

As built (#3007):

- The kernel body is `read_only_mandate && scope_rank(scope) == 1 &&
  role_rank(role) > 0`. Verus needs a body that equals its copy, and
  both rank helpers have copies. The Verus spec states the sketch above.
- The rule runs where the workflow reads the turn. `gate_turn` passes
  the flag to `read_turn` and `bounds`. Under `Enforce` `read_turn`
  gives the call a Deny with `RECEIVER_READ_ONLY`, and `decide()` acts on
  that Deny. So no waiver, no `attended` and no app Allow lowers it.
- A call adds one load count at most. A table Deny wins, then the
  receiver rule, then a table Ask. An app Deny adds no load. The speculative
  rule of #3008 joins the receiver rule as term 3.
- `Bound.refused` marks a refused call. Under `Shadow` the call runs, and
  its pivot Ask then adds no `pivot_asks` count.
- `delegate` and `durable_peer` return the path of the call. A sent Ask
  takes `Reached::Sent`, which lands `Effect` at the bound and counts one
  `opaque_steps`. A refusal before any child runs or any message goes out
  takes `Reached::NotRun`, which lands `Nothing`.
- `approved_call` reads the bound of an edited workflow-run call again,
  with no waiver. A demoted tool keeps its demoted bound. An edited bound
  that the rule refuses counts one refusal under `Shadow`, and is denied
  under `Enforce`, when the bound before the `Edit` was not refused.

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

As built (#3008):

- The kernel body is `speculative && !(verified && scope_rank(scope) <= 1
  && class.rank() == 0)`. A trusted read is a `HarnessVerified` `ReadOnly`
  call. Phase 1 has no basis for a read that an operator pins, so the rule
  refuses an app read until such a basis exists.
- `RunRules` holds the receiver flag and the speculative flag of a run.
  `read_turn` and `bounds` take it. A call adds one load count at most. A
  table Deny wins, then the speculative rule, then the receiver rule, then
  a table Ask. Under `Shadow` the call counts in `speculative_refusals`.
- The model-turn activity adds the rule after the table layer, by
  `with_run_rules`. The tool-call activity checks it first in its re-check
  and refuses with `SPECULATIVE`. Both act under `Enforce` only.
- `draw_task` takes the mode of the caller. Under `Enforce` and `Unknown`
  a draw keeps only the `ReadOnly` effect, so an old worker still refuses
  each write. `SampleInput` and `SweepInput` carry the opt-in of the
  caller as `reversibility`. The field is absent for an `Off` run, so its
  bytes do not change. A client can start `agent_sample` with any value.
  So the sample root reads its effective mode with `read_mode`, under the
  patch and the harness ceiling, before it builds the draws. A raw
  `enforce` below the ceiling then clamps no draw.
- The `sweep` row reads the draw effects from `task.allowed_effects`. A
  task with no bound gives P, which fails closed. Only a sweep that starts
  its child folds as sent and counts one `opaque_steps`. A refusal before
  the child folds as not run.
- A strategy op of a durable agent counts one `opaque_steps` for a draw
  batch that may write, under `Shadow`. The op has no run tree, so the
  batch opens no unit.
- An `Edit` of a workflow-run call reads the speculative rule again, as it
  reads the receiver rule.
- The activity tells its own speculative Deny from an app Deny by the
  exact reason text. An app tool that denies with that text counts as a
  speculative refusal.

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

As built (#2997):

- `reversibility::read_mode` runs the five steps. `drive()` calls it
  before the root tree. `open_op` calls it after the op profile read, with
  the opt-in of the profile.
- `Tree.mode` holds the recorded mode and vocab. The segment task carries
  the mode when it is not `Off`, so `child_task` copies it then.
- A fan-out child or a draw is a task with a draw or with a mandate depth
  above 0. It runs steps 1 to 4 with the mode of its parent and uses
  vocab 1. So a ceiling bounds every run, and a child history stays
  deterministic.
- The SQLite `register` adds the harness to the shared state of the
  runtime with `SqliteRuntime::insert_shared_state`. The side effect then
  reads the ceiling on both backends.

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
| V9 | A durable-peer Ask moves `Open` to `Committed` in every mode, also with a read-only mandate. An `Internal` call that is not confined and not `HarnessVerified` is never Local. `receiver_refuses` holds exactly when the mandate is read-only, the recorded scope is `Internal` and the role is not Local (#2994). | 1 |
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
| same | A memory write after a C step commits the unit. The workflow refuses a later suffix undo of the C step with `unit_committed`. After the lift of #3052 this holds for a store whose `compensates()` is false. On a store that compensates the memory write is C, and the suffix undo restores it first. Both cases are in `reversibility/registry_tests.rs`. | 1, 3 |
| same | A parent pivot, then a child's `External` write, gives an Ask. | 1 |
| same | A violation by an `FnTool` that declares `Residue` and returns no token demotes the tool. An app tool is P, so its first violation moves the unit from `Open` to `Breached`. A call under a Local or C bound moves it to `Committed` first, and a second violation moves it to `Breached`. The lib tests `a_violation_demotes_the_tool_and_raises_the_phase` and `an_app_tool_breaches_the_unit_at_its_first_violation` in `src/workflow.rs` check each phase. The demotion holds after an approval, at the next heartbeat op and across continue-as-new. Only the operator clear ends it. This case covers the demotion clause of V6 of the [phase 0 record](DESIGN-2972-0-types.md#7-verus-proof-targets). The no-token half under the lift of #3052 is `a_residue_tool_with_no_token_commits_demotes_and_then_breaches` in `agent_reversibility.rs` mod `lift`. The token half keeps the unit open. | 1, 3 |
| same | A turn with no `classes`: `Enforce` denies with "call the tool again", `Shadow` records it as unclassified. | 1 |
| same | A run with no opt-in replays byte-identically. An in-flight run that crosses the deploy stays `Off`. A run's vocab stays fixed. | 1 |
| same | A history from before the patch, with an approved call and a durable fan-out, replays under `for_replay_strict`. | 1, 2 |
| same | Two heartbeat ticks, each sending one waived email, both pass. Without the waiver each parks with a notice. | 1 |
| same | A waiver with `sources: [heartbeat]` lowers a tick's cell and not a run's. | 1 |
| same | An expired waiver does not lower a cell. The clock is injected. | 1 |
| same | A call whose class is `Unknown` asks despite a top-cell waiver. | 1 |
| `crates/autumn-harvest-agent/tests/fan_out.rs` | Under `Enforce` two delegations run serially with no `SerialReason`, and the second pivot asks. Under `Shadow` they run as child workflows and count two opaque P. | 1 |
| `crates/autumn-harvest-agent/src/reversibility/kernel.rs` and `tests/agent_reversibility.rs` | `receiver_refuses` refuses no Local call and no call without a read-only mandate. Every `HarnessVerified` built-in declares `Clean` (#2994). | 1 |
| `crates/autumn-harvest-agent/tests/agent_reversibility.rs` and `src/reversibility/landing.rs` | Phase 1 `Enforce` paths: the activity refusal of a class above the bound lands `Unknown` and counts as a violation. A Deny, a Reject and an authorization ask each leave the phase unchanged (#2995). | 1 |
| `crates/autumn-harvest-agent/tests/agent_reversibility.rs` | A clear with a matching count clears the entry at the next op start. The entry stays with `cleared` set to its count. It keeps `violations`, the phase and `followup_unit`. The lib test `a_stale_clear_cannot_erase_a_demotion_after_a_clear` in `src/reversibility/demotion.rs` checks that a stale clear cannot erase a demotion that came after another clear. It survives continue-as-new while the agent is idle (#2996). | 1 |
| same | A stale count, a missing key, an `Unknown` target or an undecodable payload clears nothing and sets `last_error`. It fails no op, so a completed peer op replies with no error. | 1 |
| same | No `Control` variant changes `demoted`: `no_control_op_changes_the_demotions` sends each one. The lib test `every_control_variant_is_named_once` in `src/agent/mod.rs` names each variant in an exhaustive match, so a new variant fails to compile until it is listed. A `PeerMessage` and a follow-up op leave `demoted` equal too. An overlay activation and a refine auto-adopt change only the profile, and `ReloadProfile` is one of the `Control` cases. | 1 |
| same | A run with no opt-in replays byte-identically. A clear sent under `Off` is not drained. | 1 |
| same | `demotions_cleared` counts each clear, and the metric emit is replay-suppressed. A replayer that sends to the counting recorder emits nothing. | 1 |
| `crates/autumn-harvest-agent/tests/durable_peers.rs` | An Ask to a durable peer, read-only or not, commits the unit at the send, also when the reply times out. A post-pivot Ask parks before the send. A receiver with a read-only mandate under `Enforce` denies an app `Internal` tool and runs a confined sandbox. Under `Shadow` it runs the tool and counts one `receiver_refusals`. With no opt-in its history is unchanged. | 1, 2 |
| `crates/autumn-harvest-agent/tests/durable_agent.rs` | Op A sends and books a follow-up; op B runs; the follow-up starts `Committed`. With `max_ops_per_run = 1` the seed crosses continue-as-new. A state without the seed starts the follow-up `Committed`. | 1 |
| `crates/autumn-harvest-agent/tests/draws.rs` | Under `Enforce` the activity denies a `draw_effects = {write}` draw with an irreversible tool. A default draw still reads. A probe with a microVM sandbox discards its files. The activity denies a probe with an app `Internal` tool. A probe and a draw refuse an app tool with `uses_workspace()` that declares `Clean`. | 1 |
| `crates/autumn-harvest-plugin/tests/reserved_signal_namespaces.rs` | On both backends the generic signal ingresses refuse `tool_demotion:clear` with `403 reserved_signal_namespace`. The `demotion` route needs the answer grant, stamps `cleared_by` and writes one audit row. A role that holds only the `approval` routes gets `403` (#2996). | 1 |
| `crates/autumn-harvest-cli/tests/integration/agents_cli.rs` | `harvest agents demotion clear` builds the by-id request with the count that it read (#2996). | 1 |

Phase 1 owns the rows marked `1, 3` and `1, 2`. A row marked `1, 3` needs
phase 3 for its second half: the suffix undo or the token. The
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
  and a guide section in `docs/agent-adapter.md`. They include
  `receiver_refusals` (#2994) and `demotions_cleared` (#2996).
- Ships: the receiver rule of [section 5.4](#54-durable-peers) and the
  landing fold of [section 5.3](#53-unit-state-the-fan-out-bound-and-the-follow-up-seed).
- Ships: the `demotion` answer kind, its route pair on both backends and
  the `demotion_cleared` value of the events `kind` (#2996).
- Ships: the CLI command
  `harvest agents demotion clear <agent_id> (--tool <name> | --mcp <server> <tool> <digest>) [--all] [--reason]`.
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

As built (#2998):

- `Tree.rev` starts empty for each run and each op. `Progress.delegated_rev`
  holds the fan-out child reports. An inline child passes its own
  `delegated_rev` to its parent.
- `run_round` counts each recorded `CallClass` of a turn at decision time,
  whether the call runs or not, as a would-be gate counts.
- `open_op` sets `AgentState.reversibility` at the first op that is not
  `Off`, so a failed op also sets it. `fold_segment` adds each op total.
- `RevCounters` gains `receiver_refusals` and `demotions_cleared` as
  zero-skipped fields. Later tickets fill them.
- A strategy op adds no draw counts. Its draws are opaque steps (#3008).

As built (#2999):

- The workflow sets `ModelTurnRequest.rev` only when the mode is not
  `Off`. #3001 fills its waivers, and #3008 binds `speculative`.
- The activity records one `CallClass` for each call, a denied call
  included. The bound is the kernel clamp of the declared class, and
  `declared` keeps the declaration when the clamp raises it. The kernel
  function `emit` then clamps each class to the vocab (V7). An unknown
  tool records `(External, Irreversible, Declared)`.
- The table is the last layer, after the app policy and the flow rules.
  Under `Enforce` the stricter answer wins, and a tie keeps the app
  decision. So a recorded table reason means that the table added the
  load. The activity skips the stand-in of a workflow-run tool.
- `reversibility::read_turn` reads the turn once before the round. A
  workflow-run call takes its `WorkflowRun::class`, and the workflow gates
  it under `Enforce`. A turn with no classes counts in
  `unclassified_turns`, and `Enforce` denies its other calls.
- A recorded value outside the vocab of the run takes the M7 panic.
- A durable `delegate` passes `read_only_mandate: false`, because no row
  reads the flag after #2994. A `sweep` passes unknown draw effects, which
  fail closed until #3008.

As built (#3000):

- The workflow sets `ToolCallRequest.rev` only when the mode is not
  `Off`. The bound is the recorded `CallClass.class`, with its scope and
  its `retriable`. A call of a turn with no classes sends the bound
  `Unknown`, so `Shadow` skips the re-check and `Enforce` refuses.
- The activity computes the live class with the clamps of the model turn
  and `emit` (R13). It sets `ToolOutcome.class` once the tool resolves, a
  refusal and an error included. `residue` and `irreversible` stay empty.
- The kernel function `exceeds` is the re-check. A live cell above the
  bound cell exceeds it. So does a live call without R eligibility under a
  bound with it, because that call is P.
- Under `Enforce` the activity refuses before `execute` with a text that
  ends "call the tool again". The refusal records the live class. Under
  `Shadow` the call runs, and the outcome records the excess. #3005 counts
  it as a violation.
- No recorded history holds an opted-in tool call without `rev`, because
  phase 1 has not shipped. So the new field needs no patch of its own.

As built (#3009):

- `reversibility::metrics::emit` sends the counters of a tree as the four
  metrics of the [hub wire shapes](DESIGN-2972.md#13-wire-shapes). It runs
  at each exit of `drive`, an error included, and before `fold_segment`.
- A durable op emits its `start` and `demotion_cleared` counts when it
  opens, because they count before its tree exists. A strategy op has no
  tree, so it emits its opaque step after its draws. This adds two emit
  points to the hub rule. Each emit is still a delta.
- `RevCounters.shadow_starts` now counts each run start and op start under
  `Shadow`. A fan-out child and a draw count their own start.
- The core handle `WorkflowContext::agent_reversibility_metrics` holds the
  durable replay check. With telemetry off it reads no replay position.
- `SqliteRuntime::set_metrics` lets a SQLite runtime send workflow metrics.
  The tests use it to check that the series sum to the reports.
- `pending_gates` and `unknown` map to no metric until #3028.

As built (#3010):

- Section 29 of [the agent adapter guide](../agent-adapter.md#29-reversibility-of-agent-writes-issue-2972)
  tells an operator how to opt in to `Shadow`, in the order that the drain
  precondition needs. It describes each rule of this phase.
- `unclassified_outcomes` now counts each ran outcome with no class, as
  [section 5.3](#53-unit-state-the-fan-out-bound-and-the-follow-up-seed)
  says. No earlier slice counted it.

Phase 1 also passes the audits of the
[hub phased plan](DESIGN-2972.md#61-audits-every-phase-passes).

## 11. Open questions

The hub keeps the numbers of the open questions. This record owns these
four. Questions 20 and 21 are closed.

Three phase 1 decisions had no number. #2994 decided the receiver rule
and the durable-peer roles in [section 5.4](#54-durable-peers). #2995
decided the outcome role before `OutcomeKind`, and #2996 decided the
demotion clear, both in
[section 5.3](#53-unit-state-the-fan-out-bound-and-the-follow-up-seed).

**17.** Fan-out under `Enforce` gives up parallelism. A sealed child unit
could restore it.

**18.** A unit carried in a new `Mandate` key would let a read-write peer
count as C. A key that asks the receiver for the receiver rule would let a
read-only peer count as Local. `Shadow` `receiver_refusals` counts at
read-only receivers measure the need (#2994).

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
