# Design — reversibility of agent writes

[ADR 0023](../adr/0023-write-reversibility.md) records the decision.
[The research report](<../../reports/Agent write reversibility classes.md>)
holds the prior art, the sources and the first plan. This record holds the
plan that the code follows. Where this record differs from the report, this
record wins. [Section 0.3](#03-corrections-to-the-report) lists the
corrections. [Section 0.4](#04-conflicts-resolved-against-the-code) records
each conflict between two positions and its resolution against the code.

The plan is split into one record per phase, listed in the
[phase index](#62-phase-index) below. This record is the hub. It holds the
shared model, the rules that span phases and the cross-cutting questions.

Tracking issue: #2972. This record read the facts below at commit `6c94681`.

**No new `WorkflowEvent` variant. No new writer of `harvest_events`. No
Postgres migration in phases 0 to 4.** The change adds new activities, one
new workflow (`agent_compensation`) and optional fields on recorded payloads.
The SQLite backend gets one additive column, `harvest_tasks.reclaims`. Phase
5 needs its own Postgres migration (the storage section of the
[phase 5 record][p5]). A run that does not opt in and meets no fault records
the same bytes as before.

---

## 0. Planning record

### 0.1 Problem

`ToolEffect` measures who can see a change. It does not say whether the
harness can take the change back. So the policy cannot tell a workspace edit
that the harness can restore from an email that it cannot recall.

The larger gap is that Harvest can lose track of whether a write happened.
Four code paths repeat a write or leave its outcome unknown today:

- the harness tool timeout returns an ordinary error, so the model calls the
  tool again under a new call id;
- a workspace save failure after a successful call re-runs the tool;
- a crash, an orphan reclaim, a lease giveback or a redrive re-runs the call;
- an interrupt cancels an `interruptible` call that is half done.

The [phase 2 record][p2] fixes the four paths.

No engine surveyed in the report lets a step declare itself a pivot. Harvest
records every decision before it runs and proves small kernels in Verus. So
it can enforce the saga rule: compensable steps, then at most one pivot, then
retriable steps only.

[Section 1.5](#15-units-and-the-pivot-rule) of this record defines the
shared unit model. The [phase 1 record][p1] enforces it.

### 0.2 Facts found before the plan, shared by several phases

These facts bind more than one phase. Each phase record lists the facts that
only it uses, with path:line. A short path is relative to
`crates/autumn-harvest-agent/src/` for an agent file, and to
`crates/autumn-harvest/src/` for an engine file.

| Fact group | Record |
|---|---|
| Tools and effects | [phase 0][p0] and [phase 2][p2], each under the subheading "Tools and effects". Its key facts are under "Idempotency keys" in [phase 3][p3] |
| Outcome paths and re-dispatch paths | [phase 2][p2] |
| Run tree, ops and units; `PeerReply`, the mandate wire and `DelegationRecord` | [phase 1][p1] |
| Idempotency keys; erasure, retention and history readers | [phase 3][p3] |
| MCP | [phase 4][p4] |
| Audit export | [phase 5][p5] |

**Capability miss**

- A worker with no handler for an activity releases the task
  (`crates/autumn-harvest/src/queue/capability_miss.rs:1-40`). Past
  `capability_miss_max_redeliveries`, the task fails with a
  `no_capable_worker:` reason (`worker/config.rs:181-186`).

[M6](#04-conflicts-resolved-against-the-code) and the
[drain precondition](#23-drain-precondition-and-old-workers) cite this fact.
So does R12 in the [phase 3 record][p3].

**Durable agent state**

- `AgentState` is `#[serde(default)]` with no `deny_unknown_fields`
  (`crates/autumn-harvest-agent/src/agent/mod.rs:1209-1222`). An old worker
  drops a new field at a checkpoint.

The [phase 1 record][p1] relies on this fact for the dropped follow-up seed
(R16). The [phase 2 record][p2] relies on it, because a rollback to an old
worker drops `AgentState.unresolved`.

**Decisions and the notice gate**

- `decide()` acts on every recorded decision of a non-batch call
  (`crates/autumn-harvest-agent/src/workflow.rs:2145-2166`). `gated_call`
  sends a notice to every run except a probe (`workflow.rs:2183-2193`).

[M1](#04-conflicts-resolved-against-the-code) cites this fact. The pivot
rule of phase 1 and the pending gate of phase 2 both run there.

**Wire and replay**

- `ToolOutcome` holds `content`, `is_error`, `workspace` and
  `authorization` (`crates/autumn-harvest-agent/src/types.rs:972-987`).
  `ToolCallRequest` has optional fields and no `deny_unknown_fields`
  (`types.rs:893-950`).
- `ctx.patched` records a marker only at the live frontier. A replay with
  no marker takes the old branch
  (`crates/autumn-harvest/src/context/workflow/determinism.rs:794-818`).
- A patch gate near a wait needs a signal probe first
  (`workflow.rs:144-151`, `2229-2234`).
- `try_wait_for_signal` never suspends
  (`crates/autumn-harvest/src/context/workflow/signals.rs:185-197`).
- A decode error of an activity result becomes a `String` error, and
  `dispatch` returns it with `?` (`workflow.rs:2480-2481`). So a strict
  enum that meets an unknown value fails the run.
- A contained workflow panic re-dispatches the task with backoff. After
  `workflow_panic_max_attempts` it fails the run
  (`crates/autumn-harvest/src/worker/strikes.rs:169-199`,
  `worker/config.rs:194-196`).

[Section 2.1](#21-mode), [section 2.2](#22-patch-ids),
[section 2.3](#23-drain-precondition-and-old-workers) and
[M7](#04-conflicts-resolved-against-the-code) use these facts.

### 0.3 Corrections to the report

| # | The report says | The code shows | This design |
|---|---|---|---|
| K1 | `attempt() > 1` marks a re-run. | SQLite crash recovery keeps `attempt`. A redrive makes a new row at attempt 1. | `ActivityContext::earlier_starts()` (the unknown outcome section of the [phase 2 record][p2]). |
| K2 | A `start_to_close` timeout re-runs the call. | It fails the run through `?`. Only a redrive re-runs it. | The in-activity budget fires first. A residual timeout still fails the run. |
| K3 | Derive `kind` from `is_error` for an outcome with no kind. | Old histories have no kind. | Derive it only under a recorded `Enforce` mode. |
| K4 | Split the save-side workspace error types in `call_tool`. | The activity knows whether the tool is confined. | The activity decides. `call_tool` does not change. |
| K5 | A Stripe hold is `Clean`, fenced by an idempotency key. | A key dedupe cannot pre-empt a delayed first request. | A key dedupe is no fence. The hold is `Residue`. |
| K6 | The harness derives a stable idempotency key. | `EditKey::for_call` and the swarm `call_key` join the ids with `:` (`memory.rs:497-505`, `swarm/tools.rs:113-116`). Joined ids can collide. | A length-prefixed, purpose-tagged key for each tool that opts in to phase 3 (the keys section of the [phase 3 record][p3]). The memory store and the swarm board keep the legacy key in v1. |
| K7 | Retention pins keep workspace before-images. | Pins need a new key form and TLA work. | No pins in v1. A workspace window ends at its op `retain`. |
| K8 | `(External, Irreversible)` is "Deny unless waived". Attended shifts any cell one step. | A modifier that lowers Deny breaks the gate order. | The cell is Ask. An operator can set an absolute Deny. Attended lowers Ask to Allow in two rows only. |
| K9 | Pivot state lives in `Progress`. | `Progress` is per child run. | Unit state lives in `Tree`. |
| K10 | The speculative rule enforces from phase 1 in every mode. | Operators may have set `draw_effects` to write. | Enforced under `Enforce`, recorded under `Shadow`. |
| K11 | Reconcile runs across later turns with a timer. | An activity with `schedule_to_close` gives the same bound. | One inline reconcile activity per unknown call. |

The report still states K5 and K6 as written. The ADR cites the report for
prior art only, and this table overrides those rows.

Each row binds the records below. The phase records cite the rows here by
link.

- K1, K2, K3, K4 and K11: the [phase 2 record][p2].
- K5, K6 and K7: the [phase 3 record][p3].
- K8: the [policy table](#14-policy-table) of this record.
- K9: [section 1.5](#15-units-and-the-pivot-rule) of this record and the
  [phase 1 record][p1].
- K10: the speculative runs of the [phase 1 record][p1].

### 0.4 Conflicts resolved against the code

Each row names two positions that the planning weighed against each other.

| # | Conflict | Resolution | Reason |
|---|---|---|---|
| M1 | One position refuses a pending-gated call at once in an unattended run. The other parks every Ask, attended or not. | One Ask rule. A pending gate parks like any Ask. A probe refuses at once. | `gated_call` sends a notice to every run except a probe (`workflow.rs:2183-2193`). So an operator can answer an unattended Ask. `can_wait` encodes ADR 0022: an end user cannot connect for an unattended run. The pending gate waits for an operator, as an approval does. Under `Enforce` a probe never makes a pending entry (the speculative runs of the [phase 1 record][p1]). |
| M2 | One position reads `retriable()` as "a repeat under the same key changes nothing". The other adds "and a repeat fails only for a transient cause". | Two declarations. `idempotent()` gates re-execution and the default reconcile. `retriable()` implies `idempotent()`. It gates the R role only on a trusted basis ([section 1.5](#15-units-and-the-pivot-rule)). | `swarm_submit` is keyed but the gate can refuse it for good (`swarm/tools.rs:4-6`). Its re-execution is safe. Forward recovery after a pivot is not. |
| M3 | Two signatures for `reconcile`, with defaults `Unknowable` and `Unknown`. | One signature with `input`, an optional capture and the `ToolContext`. The result is `Landed`, `NotLanded` or `Unknowable`. | The context gives the effect key. The capture exists only from phase 3. |
| M4 | One position allows `NotLanded` when "the target dedupes the key". The other says that a dedupe without pre-emption is no fence. | `NotLanded` needs a strongly consistent lookup by key and a fence that the reconcile itself applied. | A delayed forward request can be the first one that the target sees. A dedupe then accepts it (K5). The harness half of the contract does not stop a zombie on another worker after a lease giveback (`claimed_task.rs:374-384`). |
| M5 | One position reads the mode from the harness alone. The other needs a task opt-in, because a marker in every run changes every history. | Effective mode = the smaller of the task opt-in and the harness ceiling. Each phase that adds workflow commands has its own patch id. | A run with no opt-in records no marker. A run that started under an older phase never schedules the commands of a later phase on replay. |
| M6 | One position accepts the drain precondition for a dropped `ToolCallRequest.rev`. The other calls the drain precondition insufficient and adds the activity name `agent_tool_effect`. | Both, each where it fits. A dropped `rev` fails safe enough under drain. A request with a precondition or an undo intent goes to `agent_tool_effect`. | Without `rev` the workflow gate still decided, and strict clamps still bind draws (`sampling/draws.rs:279-295`). Without a precondition, a write runs unguarded. A capability miss fails such a run past its redelivery budget (`worker/config.rs:181-186`). So drain is still the liveness precondition. |
| M7 | One position uses `OutcomeKind::Other`. The other makes workflow-read enums strict. | Every workflow-read enum has a catch-all value. Workflow code meets it through the contained-panic path. | A strict decode error fails the run (`workflow.rs:2480-2481`). A contained panic re-dispatches the task, bounded by `workflow_panic_max_attempts` (`worker/strikes.rs:169-199`). The vocab clamp and the drain precondition keep this off the normal path. `OutcomeKind` names its catch-all `Other`, because `Unknown` is a real outcome kind. |
| M8 | One position says no migration and no Ledger profile change. The other adds a SQLite column. | No Postgres migration in phases 0 to 4. One additive SQLite column. The SQLite Ledger profiles of the claim and the two reclaims change. | The first position covered the unit state only. Phase 5 needs its own Postgres migration (the storage section of the [phase 5 record][p5]). |
| M9 | Always-on activity changes and byte-identical histories for runs with no opt-in. | The activity sets `kind` only when the request carries `rev`, and on the outcomes that the fault paths P1 to P3 make. The workflow sets `ToolCallRequest.approval`, `AgentTask.attended` and `AgentTask.waivers` only when the effective mode is not `Off`. | A run with no opt-in and no fault then records the same bytes. A strict replay compares activity inputs (`crates/autumn-harvest/src/context/workflow/new.rs:210-226`). The matcher compares the input of a child workflow (`replay/tests.rs:1506-1524`). A fault path changes the content anyway. |

### 0.5 Options and decisions

| # | Option | Verdict |
|---|---|---|
| O1 | A new rung on `ToolEffect`. | Rejected. Three constructors list variants by name and let a new one through (`policy.rs:111-139`, `flow.rs:178-189`). |
| O2 | A second axis, `Reversibility`, per call, bounded per tool. | **Chosen.** It touches no recorded `ToolEffect` string. |
| O3 | A fourth "windowed" class. | Rejected. The token carries `valid_until`, and `rev_at(t)` is non-decreasing. |

The other option rows keep their numbers and live in the phase records:

- O4 to O9, the unknown outcome: the [phase 2 record][p2].
- O10 to O18 and O27, compensation: the [phase 3 record][p3].
- O19 to O24, the unit: the [phase 1 record][p1].
- O25 and O26, MCP: the [phase 4 record][p4].

### 0.6 Reverse brainstorm: how can this design fail?

Each phase record owns its rows and keeps the source numbers.

| Rows | Record |
|---|---|
| R1 to R10 | [phase 2][p2] |
| R11, R13 to R22 | [phase 1][p1] |
| R12, R23 to R27 | [phase 3][p3] |
| R28 | [phase 4][p4] |
| R29 | [phase 5][p5] |

The `Phase` column of a row can also name a later phase. R7 names phases 2
and 3, and R19 names phases 1 and 3.

### 0.7 Six thinking hats

| Hat | Notes |
|---|---|
| White | `ToolEffect` is a strict ladder. Four paths repeat or lose a write. History already holds the pre-call head, the principal and each decision. Verus proves the authorization kernel. |
| Red | An operator wants one approval at the point of no return, not one per call. A model that reads "may have taken effect" stops retrying. |
| Black | `Enforce` gives up fan-out parallelism. A networked sandbox call is a pivot. Every app tool is `Irreversible` until it declares otherwise. A tool can claim a fence that it does not enforce. |
| Yellow | No new event, and no Postgres migration before phase 5. The safety fixes of phase 2 remove duplicate writes even for runs with no opt-in. |
| Green | Later: a lenient sub-saga mode, sealed child units for fan-out, a unit in the mandate for durable peers, a fetch-only egress capability, a hold window. |
| Blue | Types and proofs first. Shadow data next. Then the unknown outcome, then compensation, then MCP, then export. Each phase lands behind its gate. |

The Blue hat order is the order of the [phase index](#62-phase-index).

### 0.8 Out of scope

- A lenient mode in which a compensable call after a pivot opens a sub-saga.
- Concurrent fan-out under `Enforce`.
- A unit that crosses to a durable peer.
- Compensation under an operator grant.
- A hold window (send later with cancel).
- A model-visible `undo` tool. Open question 23 in the
  [phase 3 record][p3] keeps it open.
- Cross-op workspace undo for durable agents.
- Workspace retention pins ([K7](#03-corrections-to-the-report), and O13 in
  the [phase 3 record][p3]).

---

## 1. Shared model

Every phase depends on this model. Phase 0 ships its types.

### 1.1 Two axes and the call class

Scope stays `ToolEffect`. Reversibility is a second chain. The two form a
product lattice with top `(External, Irreversible)`.

```rust
#[serde(rename_all = "snake_case")]
pub enum Reversibility { Clean, Residue, Irreversible, #[serde(other)] Unknown }

#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Basis { HarnessVerified, CapabilityDerived, Probed { evidence: String },
                 Declared, #[serde(other)] Unknown }

pub struct CallClass {
    pub scope: ToolEffect,
    pub class: Reversibility,   // the bound at decision time
    pub basis: Basis,
    pub retriable: bool,
    pub confined: bool,
}
```

- **`Clean`** needs a before-image or a discard that the harness holds, a
  capture recorded before the call, and a guarded restore. A non-workspace
  target also needs a remote fence (the remote fence of the
  [phase 3 record][p3]).
- **`Residue`** is compensable, with typed residue.
- **`Irreversible`** is the default.
- A declared class below `Irreversible` counts only when the harness holds
  the undo, or when `compensates()` is true. Otherwise the harness clamps it
  to `Irreversible`, and the startup lint lists the tool.
- Tokens and `compensate` first ship in phase 3. Until then, the harness
  clamps each class with a basis other than `HarnessVerified` to
  `Irreversible`. The clamp covers the swarm `Residue` rows of the built-in
  declarations in the [phase 0 record][p0]. The clamp binds phases 0 to 2.
  The [phase 3 record][p3] lifts it.
- `HarnessVerified` needs `confinement().is_some()`, or a harness built-in
  on the fixed list of the built-in declarations in the
  [phase 0 record][p0]. An app tool never gets it.
- A workspace tool that is not confined can also reach a remote target.
  Its class is the maximum of `Clean` for its files and its declared class
  for any other target. Its basis is at best `Declared`. Its remote part
  needs a token.
- A `ReadOnly` scope with a class above `Clean` is a contradiction. The gate
  reads it as `Internal`.
- An unknown tool is `(External, Irreversible)`, not retriable.
- **Confined** means that every effect lands in the run's `WorkspaceHandle`,
  or dies with a microVM that has no network. Today only `SandboxTool` with
  isolation `>= MicroVm` and `NetworkPolicy::Deny` qualifies. `Confined` is
  a sealed in-crate value, so an app tool cannot claim it.
- The basis order for trust is
  `HarnessVerified < CapabilityDerived < Probed < Declared`.

Residue keeps three classes on the wire and a typed list per effect:

```rust
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Residue { Observation { code: String }, Interleaving { code: String },
                   Capture { code: String }, Capability { code: String },
                   SideChannel { code: String }, #[serde(other)] Unknown }
```

Content delivered to a party outside the run's control goes in
`irreversible`, not in `residue`. A code is a fixed identifier of the tool,
never remote text.

### 1.2 Tool API

Each new method is provided, so no app tool breaks.

Phases 0, 2 and 3 add the methods. The Tool API section of each record holds
its rows, defaults and notes:

- [phase 0][p0]: `reversibility`, `idempotent`, `retriable` and
  `confinement`;
- [phase 2][p2]: `reconciles` and `reconcile`, `ErrorKind::Refused`, and
  `ToolContext.attempt` and `ToolContext.approval`;
- [phase 3][p3]: `compensates`, `captures`, `classify`, `execute_effect` and
  `compensate`, and the `ToolContext` precondition and keys.

### 1.3 Wire shapes

Every new field is `serde(default, skip_serializing_if)`. A new semantic is a
new variant name, never a new field on an old variant, because serde drops an
unknown field without error. Every enum with data is internally tagged with a
catch-all unit variant. An externally tagged enum fails on an unknown data
variant.

| Type | New field | Read by | Phase |
|---|---|---|---|
| `ModelTurnRequest` | `rev: Option<RevTurn { mode, vocab, attended, waivers, speculative }>` | model-turn activity | 1 |
| `ModelTurn` | `classes: Vec<CallClass>`, parallel to `decisions` | workflow | 1 |
| `ToolCallRequest` | `rev: Option<RevCall { bound: ClassWire, scope, retriable, speculative }>` | tool-call activity | 1 |
| `ToolCallRequest` | `approval: Option<String>` | tool-call activity | 2 |
| `ToolCallRequest` | `precondition: Option<Precondition>`, `undo_intent`, `entry_digest` | `agent_tool_effect` only | 3, 4 |
| `ToolOutcome` | `kind: Option<OutcomeKind>`, `unknown: Option<UnknownOutcome>` | workflow | 2 |
| `ToolOutcome` | `class: Option<CallClass>`, `residue`, `irreversible` | workflow | 1 |
| `ToolOutcome` | `undo: Option<Box<UndoToken>>` | workflow | 3 |
| `AgentTask` | `attended: bool`, `reversibility: Option<RevMode>`, `waivers: Option<Box<[Waiver]>>` | workflow | 1 |
| `AgentProfile` | `reversibility`, `waivers` | profile read | 1 |
| `AgentState` | `followup_unit: Option<UnitSeed>`, `demoted`, `violations`, `unresolved`, `reversibility` | durable agent | 1, 2 |
| `AgentReport` | `reversibility: Option<RevCounters>` | app | 1 |

```rust
#[serde(rename_all = "snake_case")]
pub enum OutcomeKind { NoEffect, Effect, Unknown, AwaitingAuthorization,
                       #[serde(other)] Other }

pub struct UnknownOutcome { pub cause: UnknownCause, pub reconcilable: bool,
                            pub attempt: u32 }
pub enum UnknownCause { Timeout, ToolError, Rerun, Interrupted, #[serde(other)] Other }
```

Phase 0 ships these types. Each phase record summarizes its rows and links
here. The [phase 1 record][p1] holds the `AgentTask` notes and the
`child_task` rule. The [phase 2 record][p2] first produces `OutcomeKind` and
`UnknownOutcome`.

### 1.4 Policy table

Cells order as `Allow < Ask < Deny`. Rows are reversibility. Columns are
scope.

| | ReadOnly | Internal | Write | External |
|---|---|---|---|---|
| **Clean** | Allow | Allow | Allow | Ask |
| **Residue** | n/a | Allow | Ask | Ask |
| **Irreversible** | n/a | Ask | Ask | Ask |

Modifiers apply to the cell first:

- a waiver lowers its own exact `(tool, scope, class)` cell from Ask to
  Allow, and nothing else;
- a waiver on an imported tool is keyed `(server, tool, entry_digest)`. A
  live digest that differs voids it, so a waiver on the top cell does not
  survive a `tools/list_changed` demotion. A native tool's waiver carries a
  `native:` origin, so no imported name matches it;
- `AgentTask.attended` lowers Ask to Allow in the `Clean` and `Residue`
  rows only;
- an operator profile may set any cell to Deny, and that Deny is absolute;
- no modifier lowers Deny.

The final rule is the maximum of four terms:

1. the cell after modifiers;
2. the app policy with the effect, read-only and flow layers, combined by
   `Strictest` (`policy.rs:198-231`, `harness.rs:1349-1364`);
3. the speculative rule (the speculative runs of the [phase 1 record][p1]);
4. the pivot rule ([section 1.5](#15-units-and-the-pivot-rule)) and the
   pending gate (the pending gate of the [phase 2 record][p2]).

The table runs in `decide_calls` as its own `Strictest` layer, so an app
`by_name` Allow cannot lower it. `decide_calls` sees no workflow state, so
the pivot rule and the pending gate run in `decide()` and `gated_call`
(`workflow.rs:2145-2224`).

The sources of `attended` and of waivers are in the [phase 1 record][p1].

### 1.5 Units and the pivot rule

Phase 0 proves this model (V5 and V6 in the [phase 0 record][p0]). Phase 1
enforces it. Phases 2 and 3 move roles on outcomes and tokens.

**What a unit is.**

- An `agent_loop` run opens one unit at `drive()` start. Its follow-up
  segments stay in that unit.
- In a durable agent, each `UserMessage`, `PeerMessage` and
  `HeartbeatTick` op opens a fresh unit. A `FollowupDue` op continues the
  lineage of the op that booked it.
- A person's approval of a pivot-rule Ask closes the unit and opens the
  next one.
- A steer joins the running op. An interrupt ends the op and its unit.
  Control ops are not units.

Unit state in `Tree`, the fan-out bound and the follow-up seed are in the
[phase 1 record][p1].

**Roles.**

| Role | Condition |
|---|---|
| Local | One of three cases. Scope `ReadOnly` from a trusted source. Scope `Internal` with a `Confined` value or a `HarnessVerified` basis. A built-in on the fixed Local list of the built-in declarations in the [phase 0 record][p0]. Local is outside the pivot rule, and still gated per cell. |
| C | Any other call with class `Clean` or `Residue`. |
| R | Class `Irreversible` and `retriable()` on a trusted basis. |
| P | Any other call. |

- Only two sources give a trusted basis for R. One is a harness built-in on
  the fixed list of the built-in declarations in the [phase 0 record][p0],
  such as `swarm_post`. The other is an operator-pinned manifest entry.
- An app `Tool` that declares `retriable()` on an `Irreversible` call
  counts as P. Each such call is a new irreversible effect, not the retry
  of a pivot. So an app email tool cannot escape the one-pivot rule.
- The memory tool is `Internal` but writes a store that persists across
  runs. So it is not Local. It takes a role by its class.

- The gate uses the bound role from `ModelTurn.classes[i]`. The bound is
  never below the actual class, so the gate fails closed.
- The phase moves on the merged outcome, after any reconcile:
  - `NoEffect` and `AwaitingAuthorization` change nothing;
  - `Effect` takes the role of the execution class. C needs a token or a
    `HarnessVerified` basis;
  - `Unknown`, an interrupted shared call, or an outcome with no kind is P.
    A `HarnessVerified` C keeps its role, because the harness captured its
    undo before dispatch. [Section 1.1](#11-two-axes-and-the-call-class)
    limits `HarnessVerified` to confined tools and fixed built-ins, so a
    remote part never keeps C this way.
- A **violation** is one of these:
  - an actual role above the bound role;
  - a class above the bound;
  - a class below `Irreversible` with no token, on a basis other than
    `HarnessVerified`;
  - a call that ran without a needed approval.
- A violation increments `violations` and the cumulative count in `Tree`.
  It adds the tool to `Tree.demoted`. It moves `Open` to `Committed`, or
  `Committed` to `Breached`. It adds no `AgentStop` variant.

**Phase machine.**

| Phase | Role | Rule | Next phase |
|---|---|---|---|
| any | Local | Allow | unchanged |
| Open | C | Allow | Open |
| Open | P or R | Allow | Committed |
| Committed | R | Allow | Committed |
| Committed | C or P | Ask | an approval opens a new unit |
| Breached | any shared role | Ask | an approval opens a new unit |

- Every unit then matches `C* P? R*`. An R in `Open` commits the unit,
  because a step that cannot be compensated cannot be rolled back.
- The approved call is the first step of unit `seq + 1`. Its phase is
  `Open` for C and `Committed` for P or R. The old registry freezes.
- The boundary text goes in the `RequireApproval` reason that `gated_call`
  already carries into `ParkedCall`. For example: "point of no return:
  approving ends unit 3, and its 4 earlier steps can no longer be undone".
- Any approval, `Edit` included, is the boundary when the edited call still
  needs one.

The roles of a durable-peer Ask are in the [phase 1 record][p1].

---

## 2. Replay and upgrade

### 2.1 Mode

At `drive()` start and at each durable op start, a task that opts in runs
five steps:

1. `ctx.try_wait_for_signal(REVERSIBILITY_PROBE)`, the probe of
   `notice_gate` (`workflow.rs:2229-2234`);
2. the `agent_reversibility` patch;
3. `ctx.side_effect("agent.reversibility.mode", ...)`, which reads the
   harness ceiling through `ctx.state::<AgentHarness>()`;
4. effective mode = the smaller of the task or profile opt-in and the
   ceiling;
5. the later phase patches of [section 2.2](#22-patch-ids), only when the
   effective mode is not `Off`.

A task with no opt-in asks nothing, so it records no marker. Fan-out
children and draws use the mode in their parent's task.

- The ceiling defaults to `Off`.
- An opted-in task records the `agent_reversibility` marker even under a
  ceiling of `Off`. An old worker that replays that history meets an
  unknown marker and diverges. So an app sets the opt-in only after the
  workers of the previous release drain.
- Raising the ceiling above `Off`, `Shadow` included, also needs that
  drain.
- Phase 1 allows `Shadow` only. The harness refuses an `Enforce` ceiling
  until phase 2 ships, because outcome kinds first exist there.

| Mode | Behaviour |
|---|---|
| `Off` | Today's behaviour. Every old history replays as `Off`. |
| `Shadow` | Computes classes, cells, pivot state and the pending set. Records would-be Ask and Deny counts, violations and unclassified outcomes. Treats a would-be Ask as approved. Changes nothing. |
| `Enforce` | Adds the table layer, the pivot rule, the pending gate, the reconcile, the fan-out bound of 1 and the speculative rule. Denies a turn with no `classes` with "call the tool again". |

### 2.2 Patch ids

| Patch id | Gates | Phase |
|---|---|---|
| `agent_reversibility` | the mode side effect, the gate, unit state and the fan-out bound | 1 |
| `agent_reversibility_value_<name>` | one new enum value each; `vocab` is 1 plus the number that pass | 1 on |
| `agent_reversibility_unknown` | the reconcile activity, the pending gate and the outcome mapping | 2 |
| `agent_reversibility_compensation` | `agent_tool_capture`, `agent_tool_effect`, the registry and `tool_undo` | 3 |

The workflow asks each patch at the point that [section 2.1](#21-mode)
fixes. A run that started under an earlier phase keeps its commands on
replay.

### 2.3 Drain precondition and old workers

- The operator raises the ceiling above `Off` only after old workers
  drain. An app sets the opt-in only after the same drain. This is the
  liveness precondition for every phase.
- `rev` dropped by an old tool-call worker: the call runs with no re-check.
  The outcome has no kind, and the workflow counts it as P. R11 in the
  [phase 1 record][p1] covers this case.
- `precondition` and undo intents travel only to `agent_tool_effect`. An old
  worker releases the task by capability miss, so it never runs the write
  unguarded. R12 in the [phase 3 record][p3] covers this case.
- `ModelTurnRequest.rev` dropped by an old model-turn worker: the turn has
  no `classes`. `Enforce` denies each non-workflow call. `Shadow` counts the
  turn as unclassified.
- Under `Enforce`, an outcome with no kind maps to `Unknown`, not
  reconcilable, when `is_error`, and to `Effect` otherwise. The outcome is
  recorded, so the mapping is deterministic.
- A dropped `attended` or waiver list makes a run stricter. A dropped
  follow-up seed starts the follow-up `Committed`. R16 in the
  [phase 1 record][p1] covers the seed.
- A catch-all value in workflow code fails the workflow task through the
  contained-panic path ([M7](#04-conflicts-resolved-against-the-code)). The
  activity clamps any value outside `vocab` up to the next known value, so
  `Irreversible` stays reachable.

The always-on activity fixes P1 to P3 are in the [phase 2 record][p2].

### 2.4 No new event rewriter

Nothing writes `harvest_events`. The two sanctioned rewriters, erasure and
codec rotation, stay the only ones. No exception joins the list in
`CLAUDE.md`.

---

## 3. Invariant notes

| Invariant | Effect of this design |
|---|---|
| New `WorkflowEvent` variant | None. Reconcile, capture and compensation are activities. Unit state folds from recorded outcomes, signals and side effects. |
| Postgres migration | None in phases 0 to 4. Phase 5 needs one, under the naming and lock rules of the storage section of the [phase 5 record][p5]. |
| SQLite schema | One additive column, `harvest_tasks.reclaims`, through `schema::migrate`. The [phase 2 record][p2] adds it. |
| Diesel table width | No `table!` changes. |
| Ledger profiles | `docs/ledger/autumn-harvest-sqlite/queue.toml` changes for the claim `SELECT` and the two reclaim statements. No Postgres query text changes before phase 5. Phase 5 adds a profile for each new insert. The [phase 2 record][p2] changes the SQLite profiles. The [phase 5 record][p5] adds the Postgres profiles. |
| `harvest_events` append-only | No new writer ([section 2.4](#24-no-new-event-rewriter)). |
| Decision owner fence | No new lock. The new activities take no owner row. |
| Agent overlays and refine policy | A waiver key joins the refused list beside `POLICY_KEYS`. No overlay or policy row changes. |
| Erasure | Tokens and inline before-images sit in erased payload fields. The compensation run holds refs and codes only. A remote before-image expires, and a fixed hook discards it. The export holds keyed digests whose key erasure destroys. |
| Search attributes | `agent_unknown_outcome` and `agent_compensation_of`. |
| Recorded bytes | A run with no opt-in and no fault records the same bytes. |

---

## 4. Verus proof targets

The proofs go in `formal/verus/src/agent_reversibility.rs`, beside
`agent_authorization.rs`, with copies that equal their specs. The kernel
lives in `crates/autumn-harvest-agent/src/reversibility/kernel.rs`.
Regenerate `formal/verus/contracts.txt` with `UPDATE_VERUS_CONTRACTS=1`.

Each phase record holds its rows and keeps the source numbers.

| Targets | Record |
|---|---|
| V1 to V6 | [phase 0][p0] |
| V7 to V10 | [phase 1][p1] |
| V11 to V16, and the note on `earlier_starts` soundness | [phase 2][p2] |
| V17 to V24, and the TLA action of `AgentWorkspaceRetention.tla` | [phase 3][p3] |

Phases 4 and 5 have no Verus target.

---

## 5. Acceptance criteria

The issue copies this list verbatim.

Each phase record holds the criteria of that phase: [phase 1][p1],
[phase 2][p2], [phase 3][p3] and [phase 4][p4]. Phases 0 and 5 have no
criterion of their own. This record holds the two criteria that span every
phase. A question in [section 7](#7-open-questions) asks how the tracking
issue copies the split list.

- A run with no opt-in and no fault records the same bytes as before. A
  history from before each patch replays unchanged under
  `for_replay_strict`.
- No new `WorkflowEvent` variant and no new writer of `harvest_events`
  land. No Postgres migration lands in phases 0 to 4. The sanctioned
  writer list in `CLAUDE.md` does not change.

Tests: each phase record holds its test rows. A phase 1 row that names
`Enforce` lands in phase 2, when the ceiling first allows `Enforce`
([section 2.1](#21-mode)).

---

## 6. Phased plan

### 6.1 Audits every phase passes

Each phase lands behind its gate. A phase also passes these audits:
`cargo xtask audit comment-hygiene --base origin/trunk-dev`,
`audit ledger-profiles`, `audit diesel-table-width`, `audit root-files` and
`audit corpus-link-check`.

### 6.2 Phase index

Each record holds the full Ships, Gate and Risk bullets of its phase.

| Phase | Record | Scope | Gate | Ships, in brief | Status |
|---|---|---|---|---|---|
| 0 | [Agree the types][p0] | The types, the built-in declarations and the pure kernel | V1 to V6, the wire and kernel unit tests, the declaration table test and `reversibility_docs.rs` | ADR 0023, these records, a changelog fragment, the phase 0 Tool API rows, the startup lint | not started |
| 1 | [Shadow first][p1] | Classes, the table layer, the mode, units, waivers, `attended`, the fan-out bound and the speculative rule | V7 to V10 and the `Shadow` test rows of phase 1 | `ModelTurn.classes`, the activity re-check, the patch and vocab, unit state, the shadow counters and a guide section; `Shadow` only | not started |
| 2 | [The unknown outcome][p2] | The four paths, `earlier_starts`, the reconcile and the pending gate | V11 to V16, the phase 2 test rows, the phase 1 rows that name `Enforce`, and the conformance scenario | `ErrorKind::Refused`, `OutcomeKind`, P1 to P4, the SQLite column, `agent_tool_reconcile`; allows `Enforce` | not started |
| 3 | [Compensation][p3] | Keys, capture, fences, tokens and undo | V17 to V24, a TLC run of `AgentWorkspaceRetention.tla` and the phase 3 test rows | `agent_tool_capture`, `agent_tool_effect`, the registry, `tool_undo`, `agent_compensation`; lifts the class clamp | not started |
| 4 | [MCP][p4] | The import adapter, the manifest and the export hints | The phase 4 test rows | The adapter, the manifest and the `reversibility` argument of `#[workflow(mcp)]` | not started |
| 5 | [Write ledger export][p5] | The opt-in export, Postgres only | The phase 5 test row | The export, its own Postgres migration and its Ledger profiles | not started |

`Enforce` stays opt-in per task or profile. An operator turns it on only from
shadow data.

---

## 7. Open questions

This record keeps the cross-cutting questions. The other questions keep
their numbers and live in the phase records:

- 1 to 7: the [phase 2 record][p2];
- 9 to 15, 23 and 24: the [phase 3 record][p3];
- 17, 18, 20 and 21: the [phase 1 record][p1];
- 19 and 22: the [phase 0 record][p0];
- 26: the [phase 5 record][p5];
- 27: the [phase 4 record][p4].

**8.** A catch-all in workflow code relies on the contained-panic path, which
ends after `workflow_panic_max_attempts`. Does the engine need a call that
re-queues a workflow task for a newer worker with no strike?

**16.** Lenient sub-saga mode and dependency-scoped freezing wait for shadow
data.

**25.** A hold window that races a durable timer against a cancel signal.

### Questions that the split raises

- This record owns every K and M row, also where one phase uses a row. K1,
  K2 and K11 bind phase 2. K5, K6 and K7 bind phase 3. K10 binds phase 1.
  Should a phase-specific K row move to its phase record?
- The acceptance criteria now span five records (the hub and phases 1 to
  4). Does the one tracking
  issue copy the hub list plus each phase list, or does each phase get its
  own issue?
- The phase 0 guard `reversibility_docs.rs` (not yet written) checks the
  hub and each phase record.

[p0]: DESIGN-2972-0-types.md
[p1]: DESIGN-2972-1-shadow.md
[p2]: DESIGN-2972-2-unknown-outcome.md
[p3]: DESIGN-2972-3-compensation.md
[p4]: DESIGN-2972-4-mcp.md
[p5]: DESIGN-2972-5-ledger-export.md
