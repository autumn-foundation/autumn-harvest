# Design — reversibility of agent writes, phase 0: agree the types

This record is phase 0 of the
[write-reversibility design](DESIGN-2972.md), the hub.
[ADR 0023](../adr/0023-write-reversibility.md) records the decision. The hub
holds the shared model, the corrections, the conflicts and the phase index.
Where this record and the hub differ, the hub wins.

Tracking issue: #2972. This record read the facts below at commit `6c94681`.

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

The [phase 2 record](DESIGN-2972-2-unknown-outcome.md) adds
`reconciles()` and `reconcile()`. The
[phase 3 record](DESIGN-2972-3-compensation.md) adds
`compensates()`, `captures()`, `classify()`, `execute_effect()` and
`compensate()`. The [hub Tool API summary](DESIGN-2972.md#12-tool-api)
lists all of them.

### 5.3 Wire types this phase ships

Phase 0 ships the wire types and the serde rules of the hub's
[wire-shape section](DESIGN-2972.md#13-wire-shapes). Every new field is
`serde(default, skip_serializing_if)`. Every enum with data is internally
tagged with a catch-all unit variant.

- Types that gain fields: `ModelTurnRequest`, `ModelTurn`,
  `ToolCallRequest`, `ToolOutcome`, `AgentTask`, `AgentProfile`,
  `AgentState` and `AgentReport`.
- New types, among them: `RevTurn`, `RevCall`, `ClassWire`, `RevMode`,
  `Waiver`, `UnitSeed`, `RevCounters`, `OutcomeKind`, `UnknownOutcome` and
  `UnknownCause`. The hub wire table names each field and its type.

Phase 0 defines `OutcomeKind` and `UnknownOutcome` and tests their decode.
The [phase 2 record](DESIGN-2972-2-unknown-outcome.md) is the
first phase that produces them. Each later phase first sets its own fields.

### 5.4 Built-in declarations

| Tool | Scope | Class | Basis | Idempotent | Retriable | Role |
|---|---|---|---|---|---|---|
| `load_skill`, `swarm_board` | ReadOnly | Clean | trusted | yes | yes | Local |
| `schedule_followup`, `save_progress`, state memory, inline `delegate` | Internal | Clean | HarnessVerified | yes | yes | Local |
| durable `delegate` | per the [hub units section](DESIGN-2972.md#15-units-and-the-pivot-rule) | | | | | P or Local |
| `sweep` | Local under `Enforce`; opaque P under `Shadow` when draw effects include `Write` or `External` | | | | | |
| memory store tool | Internal | Residue; `Irreversible` until phase 3 | Declared | yes | yes | R until phase 3, then C |
| sandbox, microVM, no network | Internal | Clean | HarnessVerified | yes | yes | Local |
| sandbox, host process | Write | Irreversible | CapabilityDerived | no | no | P |
| sandbox, network allowed | External | Irreversible | CapabilityDerived | no | no | P |
| `swarm_post` | Write | Irreversible | append-only log | yes | yes | R |
| `swarm_claim` | Write | Residue; `Irreversible` until phase 3 | release at the claimed epoch | no | no | C; P until phase 3 |
| `swarm_renew` | Write | Irreversible, with `Interleaving` residue | no compensation | yes | yes | Local |
| `swarm_release` | Write | Irreversible | no compensation | yes | yes | R |
| `swarm_submit` | Write | Irreversible | none | yes | no | P |

The fixed lists that the hub's [two-axes section](DESIGN-2972.md#11-two-axes-and-the-call-class)
and [units section](DESIGN-2972.md#15-units-and-the-pivot-rule) name come from this table:

- `HarnessVerified`: the rows with that basis.
- R on a trusted basis: `swarm_post`, `swarm_release`, and the memory store
  tool until phase 3.
- Local by name: `swarm_renew`. It only moves the lease end of a claim that
  the member holds. The workflow records it as `Interleaving` residue.

No inverse reaches a claim that its own step did not create. So a renew
never releases a claim that an earlier op took. `swarm_release` has no
inverse, because a new claim takes a new epoch, not the released one.

Workflow-run tools take their class from a static table in workflow code,
because `WorkflowTool` is a generic `Internal` stand-in
(`harness.rs:2193-2224`).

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
| V3 | A `ReadOnly` scope above `Clean` gates as `Internal`. An unknown tool and an `Unknown` value gate as top. | 0 |
| V4 | `final = max(cell, app layers, speculative, pivot, pending)` is never laxer than any term. | 0 |
| V5 | With approval as the only boundary, the shared roles of every unit match `C* ((P \| R) R*)?`, which equals `C* P? R*`. An app `retriable()` on an `Irreversible` call is P. A waived `External` call after a pivot still asks. | 0 |
| V6 | A violation only raises the phase. `Breached` forces Ask on each shared step until a boundary. A demotion and the cumulative violation count cross units, ops and continue-as-new. | 0 |

## 8. Acceptance criteria

Phase 0 has no acceptance criterion of its own. The
[hub acceptance criteria](DESIGN-2972.md#5-acceptance-criteria) hold the shared
rows, such as byte-identical histories for a run with no opt-in.

## 9. Tests

| File | Case | Phase |
|---|---|---|
| `crates/autumn-harvest-agent/src/reversibility/` unit tests | Each kernel function over its full input space. | 0 |
| same | Old `ToolCallRequest`, `ModelTurn`, `ToolOutcome`, `AgentTask` and `AgentState` JSON decode. The encoder omits each new field when unset. | 0 |
| same | An unknown `ClassWire` kind decodes to its catch-all. `OutcomeKind` decodes `future_kind` to `Other`. | 0 |
| `crates/autumn-harvest-agent/tests/reversibility_docs.rs` | The ADR, the hub, each phase record, the guide section and the changelog fragment exist and link each other. | 0 |
| `crates/autumn-harvest-agent/tests/agent_reversibility.rs` (new) | The startup lint lists undeclared tools and a `retriable` tool that is not `idempotent`. A table-driven test checks each built-in row of [section 5.4](#54-built-in-declarations). | 0 |

The [phase 3 record](DESIGN-2972-3-compensation.md) holds the
key collision cases of the kernel tests. It also holds the catch-all cases
of `Precondition`, `UndoToken`, `BeforeImageRef` and `Inverse`.

## 10. Gate and what it ships

- Ships: ADR 0023 and its index row, the hub and phase records and a
  changelog fragment.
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

**22.** Is `swarm_post` R, or P because other members observe it?
