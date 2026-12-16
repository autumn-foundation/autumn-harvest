# Design — reversibility of agent writes, phase 0: agree the types

This record is phase 0 of the
[write-reversibility design](DESIGN-2972.md), the hub.
[ADR 0023](../adr/0023-write-reversibility.md) records the decision. The hub
holds the shared model, the corrections, the conflicts and the phase index.
Where this record and the hub differ, the hub wins.

Tracking issue: #2972. This record read the facts below at commit `6c94681`.
The phase 0 decisions (#2980 to #2983) read the code at commit `ac29833`.

**Phase 0 ships the types, the pure kernel, the built-in declarations and
the startup lint only.** No runtime behaviour changes. Phase 0 adds no
patch, no marker, no `WorkflowEvent` variant and no migration.

---

## 1. Problem

`ToolEffect` measures who can see a change. It does not say whether the
harness can take the change back. So the policy cannot tell a workspace edit
that the harness can restore from an email that it cannot recall.

Phase 0 agrees on the second axis before any behaviour changes. The
[hub problem](DESIGN-2972.md#01-problem) states the larger gap: the code
paths that repeat a write or leave its outcome unknown.

## 2. Facts found before the plan

**Tools and effects**

- `ToolEffect` is the ladder `ReadOnly < Internal < Write < External`, with
  strict snake_case serde (`crates/autumn-harvest-agent/src/tool.rs:17-55`).
- `Tool::effect` defaults to `Write` (`tool.rs:152-156`). `uses_workspace`
  is a static opt-in (`tool.rs:173-178`). `execute` returns only a
  `Value` or an `AgentError` (`tool.rs:146-150`).

**Sandbox and memory**

- `SandboxTool` is `External` with network, `Internal` in a microVM with no
  network, and `Write` in a host process
  (`crates/autumn-harvest-agent/src/sandbox.rs:217-228`).
- The memory tool is `Internal` but writes a store, not the workspace
  (`crates/autumn-harvest-agent/src/memory.rs:1049-1051`). So `Internal`
  does not mean confined.

Both facts feed the built-in declaration table of
[section 5.4](#54-built-in-declarations). The hub holds the cross-cutting
facts.

## 3. Options and decisions

The hub chose O2, a second axis `Reversibility` per call and bounded per
tool. It rejected a new `ToolEffect` rung (O1) and a fourth "windowed" class
(O3). The [hub options section](DESIGN-2972.md#05-options-and-decisions) records each
reason.

## 4. Reverse brainstorm

Phase 0 has no reverse-brainstorm row of its own. No failure row of the
design names phase 0. The
[hub reverse-brainstorm index](DESIGN-2972.md#06-reverse-brainstorm-how-can-this-design-fail) lists each
row and the record that owns it.

## 5. Design

### 5.1 Types this phase ships

Phase 0 ships the types of the hub's
[two-axes section](DESIGN-2972.md#11-two-axes-and-the-call-class): `Reversibility`, `Basis`,
`CallClass`, the sealed `Confined` value and `Residue`. Scope stays
`ToolEffect`, and the two axes form a product lattice with top
`(External, Irreversible)`. Until phase 3, the harness clamps each class
with a basis other than `HarnessVerified` to `Irreversible`. The hub holds
the code and every rule.

### 5.2 Tool API: phase 0 methods

Each new method is provided, so no app tool breaks.

| Method | Default | Phase |
|---|---|---|
| `fn reversibility(&self) -> Reversibility` | `Irreversible` | 0 |
| `fn idempotent(&self) -> bool` | `false` | 0 |
| `fn retriable(&self) -> bool` | `false`; `true` with `idempotent() == false` is a lint error and reads as `false` | 0 |
| `fn confinement(&self) -> Option<Confined>` | `None` | 0 |
| `fn builtin(&self) -> Option<Builtin>` | `None` | 0 |

`Confined` and `Builtin` are sealed, so an app tool can only return
`None`. `FnTool` has setters for the three plain values and none for the
sealed ones. The free function `declared_retriable` is the one reader of
the effective flag: it holds only when `retriable()` and `idempotent()`
both hold (#2985).

The startup lint reads these methods (#2992). `AgentHarness::tool` runs it
on each app tool and logs each finding with `tracing`. Startup never fails,
and the lint changes no behaviour.

- `undeclared` (warning): the class is `Unknown`, or the tool returns each
  default value. A tool that declares `idempotent()` or `retriable()` is
  declared.
- `clamped` (warning): a class below `Irreversible` on a basis other than
  `HarnessVerified`. The clamp raises it.
- `unsafe_retriable` (error): `retriable()` without `idempotent()`.

A tool whose own `Builtin` marker binds is skipped, because the table test
pins each built-in. A wrapper that forwards the marker of another tool is
linted. The pure functions are `reversibility::lint_tool` and
`reversibility::startup_lint`.

The [phase 2 record](DESIGN-2972-2-unknown-outcome.md) adds
`reconciles()` and `reconcile()`. The
[phase 3 record](DESIGN-2972-3-compensation.md) adds
`compensates()`, `captures()`, `classify()`, `execute_effect()` and
`compensate()`. The [hub Tool API summary](DESIGN-2972.md#12-tool-api)
lists all of them.

Phase 0 ships neither `Classified` nor `UndoToken`. The phase 2 record ships
both opaque, and the phase 3 record fills them (#3011).

### 5.3 Wire types this phase ships

Phase 0 ships the wire types and the serde rules of the hub's
[wire-shape section](DESIGN-2972.md#13-wire-shapes). Every new field on an
existing type is `serde(default, skip_serializing_if)`. A new type may
require its inner keys, because no old JSON holds it. Every enum with data
is internally tagged with a catch-all unit variant.

- Types that gain fields: `ModelTurnRequest`, `ModelTurn`,
  `ToolCallRequest`, `ToolOutcome`, `AgentTask`, `AgentProfile`,
  `AgentState` and `AgentReport`. `CallClass` gains `declared` (#2982).
- New types, among them: `RevTurn`, `RevCall`, `RevMode`, `Waiver`,
  `WaiverSource`, `UnitSeed`, `SeedPhase`, `Demotion`,
  `IrreversibleEffect`, `RevCounters`, `BasisCells`, `CellCounts`,
  `UnknownCounts`, `OutcomeKind`, `UnknownOutcome` and `UnknownCause`. The
  hub wire table names each field and its type.
- No separate class enum ships. `RevCall.bound` is a `Reversibility`
  (#2983).
- `Waiver` ships both variants, `native` and `mcp`, and its catch-all
  (#2981).
- `CallClass`, `RevCall`, `RevTurn`, `UnknownOutcome`, `UnitSeed` and
  `Demotion` are `#[non_exhaustive]`, because a later phase adds fields to
  them. A field added later then breaks no struct literal outside the
  crate. `CallClass::new` builds a class, and `Demotion` has a `Default`.
- Phase 2 ships `Classified`, `UndoToken`, `Reconciled` and
  `ReconcileRequest` `#[non_exhaustive]` for the same reason (#3011).
  `Reconciled` is not a wire type, so the enum rule does not bind it.
- `reversibility::native_key` and `reversibility::mcp_key` build the tool
  key of a waiver and of an `AgentState.demoted` entry. The hub
  wire-shape section fixes the key text.

#2988 ships the call and outcome types, with `RevMode` because `RevCall`
holds it, and the fields of `ModelTurn`, `ToolCallRequest` and
`ToolOutcome`. #2989 ships the rest. It boxes the counters on `AgentState`
and `AgentReport`, which keeps the wire shape and the frame sizes. The
same release adds `GATE_KEYS`, so no overlay, op or refine input can set
a new gate field.

Phase 0 defines `OutcomeKind` and `UnknownOutcome` and tests their decode.
The [phase 2 record](DESIGN-2972-2-unknown-outcome.md) is the
first phase that produces them. Each later phase first sets its own fields.

### 5.4 Built-in declarations

Each row holds one `Basis` variant and one role (#2980). A tool whose
declaration changes by mode or by phase has one row per case.

| Tool | Scope | Class | Basis | Idempotent | Retriable | Role |
|---|---|---|---|---|---|---|
| `load_skill`, `swarm_board` | ReadOnly | Clean | HarnessVerified | yes | yes | Local |
| `schedule_followup` | Internal | Clean | HarnessVerified | yes | yes | Local |
| `save_progress`, state memory, inline `delegate` | Internal | Clean | HarnessVerified | no | no | Local |
| durable `delegate`, every case | Internal | Irreversible | Declared | no | no | P |
| `sweep`, `Enforce` | Internal | Clean | HarnessVerified | no | no | Local |
| `sweep`, `Shadow`, draw effects `ReadOnly` only | Internal | Clean | HarnessVerified | no | no | Local |
| `sweep`, `Shadow`, any other draw effects | Internal | Irreversible | Declared | no | no | P |
| memory store tool | Internal | Residue; `Irreversible` until phase 3 | Declared | yes | yes | R |
| sandbox, microVM, no network | Internal | Clean | HarnessVerified | no | no | Local |
| sandbox, host process | Write | Irreversible | CapabilityDerived | no | no | P |
| sandbox, network allowed | External | Irreversible | CapabilityDerived | no | no | P |
| `swarm_post` | Write | Irreversible | Declared | yes | no | P |
| `swarm_claim` | Write | Residue; `Irreversible` until phase 3 | Declared | no | no | P |
| `swarm_renew` | Write | Irreversible | Declared | no | no | P; Local once question 30 closes |
| `swarm_release` | Write | Irreversible | Declared | yes | yes | R |
| `swarm_submit` | Write | Irreversible | Declared | yes | no | P |

- The Role column holds the role of phases 0 to 2, under the class clamp.
  Phase 3 lifts the clamp. The memory store tool is then C. `swarm_claim`
  is then C, and a release at the claimed epoch compensates it.
  - As built (#3052): the lift applies only in a run that passed the phase
    3 patch. The memory store tool is C only on a store that compensates.
    On any other store it keeps the clamp and the role R. The table test
    `native_builtin_declarations` pins the lifted class and role of each
    row.
- A row is idempotent only when a repeat under the same call key changes
  nothing more. Four Local rows do not read the key, so they are neither
  idempotent nor retriable. Their Local role does not depend on the flags.
  - The confined sandbox runs the code again on the workspace that it
    mounts. Its `Confined` value keeps it Local.
  - `save_progress` writes the notes again, so the last call wins.
  - State memory applies its edit again. The memory store tool reads the
    key through its edit key, so it stays idempotent.
  - An inline `delegate` runs the peer again under a new run id and uses
    one more fan-out slot. Each child call still passes its own gate.
- Each `Clean` `HarnessVerified` Local row names a harness-held undo
  (#3044). The workflow keeps the state that `schedule_followup`,
  `save_progress`, state memory or an inline `delegate` changes before
  the call, and a live undo puts it back. The confined sandbox undoes
  through its workspace link (#3043). Each such undo has the fence
  `HarnessHistory`. [Phase 3 section 5.4](DESIGN-2972-3-compensation.md#54-compensation-and-undo-tokens)
  holds the rules.
- `swarm_renew` is neither idempotent nor retriable. It does not read its
  call key, and a repeat sets the lease end again from the clock.
- `swarm_renew` records `Interleaving` residue. `swarm_renew`,
  `swarm_release` and `swarm_submit` have no compensation.
- A Basis cell names the ground of the class. It does not give the trust of
  a role. The sealed `Builtin` marker and the name on a fixed list give
  that trust.
- `swarm_post` is P. Each call with a new call id adds a post that other
  members read after their cursor. Its key makes only a re-run of one call
  land once (`swarm/tools.rs:113-116`, `239-251`).
- The two `ReadOnly` built-ins carry `HarnessVerified`, so the clamp never
  raises them. With `Declared`, the gate would read each call as
  `(Internal, Irreversible)`, and each `Clean` outcome would count as a
  violation.
- The durable `delegate` row keeps the `Internal` scope of `WorkflowTool`.
  Its class stays `Irreversible`, because the receiver's Local effects are
  not discarded. #2994 removed its read-only Local row: the caller cannot
  see the receiver's mode, and a read-only receiver still runs app
  `ReadOnly` tools, which are P.
- An `Internal` draw can run an unconfined app tool. So a `Shadow` sweep
  with `Internal` draw effects is P, by V9 of the
  [phase 1 record](DESIGN-2972-1-shadow.md#7-verus-proof-targets).
- `swarm_post` P has a cost. Under `Enforce`, a waived post after a claim
  asks again. Shadow counters measure that cost before `Enforce`.

The fixed lists that the hub's [two-axes section](DESIGN-2972.md#11-two-axes-and-the-call-class)
and [units section](DESIGN-2972.md#15-units-and-the-pivot-rule) name come from this table:

- `HarnessVerified`: the rows with that basis. They cover `load_skill`,
  `swarm_board` and the `sweep` Local rows.
- R on a trusted basis: `swarm_release`, and the memory store tool until
  phase 3. The harness records `CallClass.retriable` as `true` only for
  these entries.
- Local by name: `swarm_renew`. It only moves the lease end of a claim that
  the member holds. The workflow records it as `Interleaving` residue.
  Until question 30 of the [hub](DESIGN-2972.md#7-open-questions) closes,
  the workflow grants it from a recorded fact, never from the name alone.
  So its recorded class alone gives P, and the table test pins both.

`reversibility::declared_class` derives the `CallClass` of each row
(#2990). It gives the declaration before the clamp. The phase 1 recorder
clamps `class` and sets `declared` when the clamp changes it. A list entry
needs the sealed `Builtin` marker and the name. Each
marker names the concrete type of the tool that built it, and a `Builtin`
marker also names its entry. So a wrapper that forwards the marker of a
built-in gains no trust, and neither does a renamed sandbox. `Tool` has
`Any` as a supertrait for this check.

No inverse reaches a claim that its own step did not create. So a renew
never releases a claim that an earlier op took. `swarm_release` has no
inverse, because a new claim takes a new epoch, not the released one.

Workflow-run tools take their class from a static table in workflow code,
because `WorkflowTool` is a generic `Internal` stand-in
(`harness.rs:2191-2230`).

`reversibility::WORKFLOW_TOOLS` is that table (#2991). It keys each tool by
its name and its task setting, in the order that `run_tool` tests them. A
name without its setting is no workflow-run tool. The call then reaches the
harness as an app tool and gets `Declared`. `reversibility::workflow_run`
looks a call up. A `delegate` call is inline or durable by its peer.
`WorkflowRun::class` takes the mode, whether the outbound mandate is
read-only and the draw effects. Phase 1 passes them. After #2994 no row
reads the mandate flag. It stays for question 18 of the
[phase 1 record](DESIGN-2972-1-shadow.md#11-open-questions).

- `HARNESS_VERIFIED` holds typed entries. A workflow entry names its
  `WorkflowRun`, never a bare name. So state memory gives the memory store
  tool no trust, although both are named `memory`.
- A `sweep` gets `HarnessVerified` only in its Local rows. A durable
  `delegate` and every other case record `(Internal, Irreversible,
  Declared)`.
- `Off` and an `Unknown` mode take the "any other" rows. Draw effects that
  the caller does not know are not `ReadOnly` only. An empty draw-effect
  set allows no tool, so it counts as `ReadOnly` only.
- No workflow-run tool is on the trusted R list, so each records
  `retriable == false`.

The memory compensation and the legacy keys of the memory store and the
swarm board ship in phase 3. The
[phase 3 record](DESIGN-2972-3-compensation.md) holds them.

## 6. Replay and upgrade

Phase 0 changes no runtime behaviour, so it adds no patch id and no mode.
The encoder omits each new wire field when unset ([section 9](#9-tests)). The
[hub replay and upgrade section](DESIGN-2972.md#2-replay-and-upgrade) holds the
mode, the patch ids and the drain precondition of the later phases.

## 7. Verus proof targets

The proofs go in `formal/verus/src/agent_reversibility.rs`. The kernel
lives in `crates/autumn-harvest-agent/src/reversibility/kernel.rs`. The
[hub Verus section](DESIGN-2972.md#4-verus-proof-targets) states the contract
regeneration and indexes every target.

| # | Target | Phase |
|---|---|---|
| V1 | The product order is a lattice. `<=` is antisymmetric and not total. | 0 |
| V2 | The gate is monotone in `(scope, class, basis, unwaived, unattended)`. A waiver lowers only its own cell from Ask to Allow. Attended lowers only Ask to Allow in the `Clean` and `Residue` rows. No modifier lowers Deny. | 0 |
| V3 | A `ReadOnly` scope above `Clean` gates as `Internal`. An unknown tool and an `Unknown` class gate as top. An unknown basis is not top: the clamp reads it as `Declared`, so a waiver on the clamped cell matches it. | 0 |
| V4 | `final = max(cell, app layers, speculative, pivot, pending)` is never laxer than any term. | 0 |
| V5 | With approval as the only boundary, after a step of a unit lands as P or R, or breaks its bound, each later shared step of that unit has bound R. A later step that lands as P breaks its bound. So a unit reads as `C* ((P \| R) R*)?`, which equals `C* P? R*`, at its outcome roles until it commits, and at its bound roles after. An app `retriable()` on an `Irreversible` call is P. A waived `External` call that is not trusted R still asks after a pivot. | 0 |
| V6 | A violation only raises the phase. `Breached` forces Ask on each shared step until a boundary. The cumulative violation count crosses units, ops and continue-as-new. A demotion crosses them too. Phase 1 first stores a demotion, so its demotion test covers that clause. | 0, 1 |

Notes on V3, V5 and V6:

- V3. An unknown basis is less trusted than every known one. The clamp
  already reads its class as `Irreversible`, and the scope is known. So
  the gated cell bounds the call, and a waiver on that cell may lower it.
  An unknown tool and an `Unknown` class have no such bound, so they gate
  as top.
- V5. The gate reads the bound role, but the phase moves on the outcome
  role of the [hub units section](DESIGN-2972.md#15-units-and-the-pivot-rule).
  An outcome role can sit below the bound. A bound P that lands as C with a
  token keeps the unit `Open`, so a second bound P runs. So neither the
  bound roles alone nor the outcome roles alone match `C* P? R*`. The
  proof composes `outcome_role`, `violated` and `settle`. It passes the
  outcome role to `violated` as the actual role, and phase 1 does the same.
- V5. A trusted R `External` call after a pivot runs. No `External`
  built-in is on the trusted R list. An operator-pinned R entry of phase 4
  would be such a call, so phase 4 revisits this point.
- V6. Phase 0 stores no demotion, so a phase 0 proof of the demotion clause
  would hold by construction. The phase 1 test of a tool that declares
  `Residue` and returns no token covers it. The phase 1 operator clear is
  the only removal of a demotion (#2996). Its tests cover that.

## 8. Acceptance criteria

Phase 0 has no acceptance criterion of its own. The
[hub acceptance criteria](DESIGN-2972.md#5-acceptance-criteria) hold the shared
rows, such as byte-identical histories for a run with no opt-in.

## 9. Tests

| File | Case | Phase |
|---|---|---|
| `crates/autumn-harvest-agent/src/reversibility/` unit tests | Each kernel function over its full input space. | 0 |
| same | Old `ToolCallRequest`, `ModelTurn`, `ToolOutcome`, `AgentTask` and `AgentState` JSON decode. The encoder omits each new field when unset. | 0 |
| same | An unknown `Reversibility`, `RevMode` or `SeedPhase` value decodes to `Unknown`. `{"kind":"future_kind"}` decodes to `IrreversibleEffect::Unknown`. `OutcomeKind` decodes `future_kind` to `Other`. A `RevCall` with an unknown field fails the decode (#2983). | 0 |
| same | `emit(c, vocab)` never returns `Unknown` and never lowers `c`. `SeedPhase::to_phase` maps `Unknown`, a value outside the vocab and a missing phase to `Breached` (#2983). | 0 |
| same | A `Waiver` with an unknown variant decodes to `Unknown`. An unknown key inside a known variant fails. A missing `kind`, `sources` or `expires_at` fails. `class: future_x` gives `Unknown`. `sources: [future]` gives `{Unknown}`. An empty list is omitted on encode, and an old `AgentTask` decodes with none. `WaiverSource` names equal `ReportSource` names (#2981). | 0 |
| same | `Some(RevCounters::default())` encodes `{}`. Old `AgentState` and `AgentReport` JSON with no counters decodes. The unknown class, the unknown basis, `ReadOnly` above `Clean` and an unknown tool fold to the cells of the [hub wire shapes](DESIGN-2972.md#13-wire-shapes). The added-load counts are disjoint. Every field at `u64::MAX` encodes under 8 KiB. A `CallClass` with no `declared` decodes and counts at `class` (#2982). | 0 |
| `crates/autumn-harvest-agent/tests/reversibility_docs.rs` | The ADR, the hub, each phase record, the guide section and the changelog fragment exist and link each other. | 0 |
| `crates/autumn-harvest-agent/tests/agent_reversibility.rs` (new) | The startup lint lists undeclared tools and a `retriable` tool that is not `idempotent`. A table-driven test checks each built-in row of [section 5.4](#54-built-in-declarations). | 0 |
| same | `swarm_post` records `(Write, Irreversible, Declared)`, is idempotent, is not retriable, and records `retriable == false`. `swarm_release` records `retriable == true`. An app tool named `swarm_release` that declares `retriable()` records `retriable == false` and basis `Declared`. `load_skill` and `swarm_board` record `(ReadOnly, Clean, HarnessVerified)`, and their kernel cell is Allow. `swarm_claim` is not idempotent (#2980). | 0 |
| same | The startup lint lists each waiver that is `Unknown` or has an `Unknown` class or source. It also lists a waiver with an empty source set, and one expired at startup. It lists one that names an unregistered tool, and one whose cell the tool no longer reaches (#2981). | 0 |

Three cases of the rows above did not ship in phase 0. Each one lands with
the phase 1 code that first reads it:

- `emit(c, vocab)` lands with the vocab clamp of the model-turn activity
  (#2999).
- The fold of a class to its counter cells lands with the counters of the
  run tree (#2998). Phase 0 ships the counter types and their serde rules.
- The waiver rows of the startup lint land with the waivers (#3001). Phase 0
  ships the tool findings of the lint.

The [phase 3 record](DESIGN-2972-3-compensation.md) holds the
key collision cases of the kernel tests. It also holds the catch-all cases
of `Precondition`, `BeforeImageRef` and `Inverse`, and the case of an
`UndoToken` with an unknown `v`.

## 10. Gate and what it ships

- Ships: ADR 0023 and its index row, the hub and phase records, a
  changelog fragment and
  [section 29 of the agent guide](../agent-adapter.md#29-reversibility-of-agent-writes-issue-2972).
- Ships: the phase 0 rows of [section 5.2](#52-tool-api-phase-0-methods),
  and the types of the hub's [two-axes section](DESIGN-2972.md#11-two-axes-and-the-call-class)
  and [wire-shape section](DESIGN-2972.md#13-wire-shapes).
- Ships: the built-in declarations, the startup lint and the pure kernel.
- Gate: V1 to V6, the wire and kernel unit tests, the declaration table test
  and `reversibility_docs.rs`.
- Risk retired: agreement on the axes, the table and the unit.

Phase 0 also passes the audits of the
[hub phased plan](DESIGN-2972.md#61-audits-every-phase-passes).

## 11. Open questions

The hub keeps the numbers of the open questions. This record owns these two.

**19.** A networked sandbox call is a pivot. A fetch-only egress capability
is the path to a lower class.

**22. Closed (#2980).** `swarm_post` is P. Each call is a new irreversible
effect that other members read, as an app `retriable()` call is. It stays
`idempotent()` and declares `retriable() == false`, as `swarm_submit` does.
