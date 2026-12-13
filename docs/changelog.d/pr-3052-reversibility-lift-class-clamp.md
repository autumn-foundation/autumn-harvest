## Agent: lift the class clamp and close the phase 3 gate (issue #3052)

Part of epic #2972, phase 3 ("compensation"). Record sections 1, 5.5, 7, 8
and 10 of `docs/design/DESIGN-2972-3-compensation.md`, and hub sections 1.1
and 6.2 of `docs/design/DESIGN-2972.md`.

**The lift.** Until now the harness read each class below `Irreversible`
as `Irreversible`, unless its basis was `HarnessVerified`. In an `Enforce`
run that passed the `agent_reversibility_compensation` patch, on a worker
whose undo window is above zero, a class below `Irreversible` now counts
when the harness holds the undo or the tool returns `true` from
`compensates()`.
Such a call is a C step. A C step with no token is a violation, so the unit
commits or breaches and the tool is demoted.

**`Shadow` only records.** A `Shadow` run asks the phase 3 patch in the
same place, but no phase 3 command acts in it (`RevRun::acts`). It
schedules no capture, so a failed capture refuses nothing. Each call takes
the plain path of phase 2, with no precondition and no undo intent, so it
mints no token. The run keeps no registry, so end compensation, the
readback and a live `tool_undo` never act. Its classes keep the clamp, so
the lift adds no R19 violation and no demotion, and its counters equal
those of phase 2. Phase 3 is not on `trunk-dev` and not in a release. So a
history that a `Shadow` run of this branch recorded with a phase 3
activity needs no versioning patch.

**R19.** A tool that declares a class below `Irreversible` and does not
compensate still reads as `Irreversible`. A call of it that runs with no
token is now a violation in a lifted run. A read and a trusted R call claim
no undo. `FnTool` has no `compensates` setter, so declare `Irreversible` on
an `FnTool` that writes.

**Built-ins.** The memory store tool on a store that compensates, and
`swarm_claim`, now read as `Residue` and C. A live undo of either now
compensates, where it got `unit_committed` before. The #2992 exemption of
the marked built-ins holds: the declaration table test pins each lifted
row.

**Kernel and proofs.** `kernel::lift`, `kernel::accepted_class`,
`kernel::harness_verified`, `kernel::rev_at` and `kernel::lifted_role` are
new. Verus proves V23 and V24 in `formal/verus/src/agent_reversibility.rs`.
Only a precondition that the target enforced lowers the class of a captured
call. `declared_class` reads `harness_verified`, and the compensate check
reads `rev_at`.

**Routes.** The phase 3 route walk proves that of the management API routes
only the `undo` answer routes and the post-terminal route accept an undo,
each under the answer grant. The Postgres route undo test now restores a C
step through an installed `postgres::Sources`.

**Docs.** The new upgrade guide `docs/upgrading/agent-compensation.md`
lists the drain, the registrations, the undo source, the lift and each
struct literal that breaks. Guide section 29 gains "The lift of the class
clamp". The hub phase index marks phase 3 landed.

A run with no opt-in and a run without the patch record the same bytes as
before. No migration, no new query, no new patch and no new
`WorkflowEvent` variant.

**Tests.** `agent_reversibility.rs` mod `lift` holds the failing-first
case and both halves of phase 1 row 7. The declaration table test pins
the lifted rows. Kernel, fold and workflow unit tests cover `lift`,
`accepted_class`, `harness_verified`, `rev_at`, `lifted_role` and the R19
fold. The plugin route walk, the Postgres route undo and the SQLite
parity suites pass. A TLC run of `AgentWorkspaceRetention.tla` passes.

### Review fixes (issue #3052)

The review of phase 3 found these defects. Each fix has a unit test that
failed before it.

- The fold, the admission and the compensation input key each call on the
  canonical execution id, so a second spelling never reopens a token.
- A compensate that failed or timed out for good records `InDoubt`. The
  compensation run no longer fails on it.
- A `NotLanded` compensate that queues a readback keeps the remote copies.
  `CompensateRequest.readback_follows` carries that, and it is absent from
  the bytes when false.
- A tool token counts only after the `token_holds` and remote fence checks.
  A refused token is reported as `Violation::TokenRefused`.
- `KeyedCreate` counts only for an `IfAbsent` at the forward key itself.
- A compensating tool that `undo_window(ZERO)` clamps claims no undo.
- The discard scan keeps the principal of each call.
- The plugin route starts the compensation run on the queue of the root.
- The compensation run drains requests that came during its close.
- An undo anchors in the open unit only.
- A reset or fork copy refuses each copied token with `copied_token`.
- The agent-compensation route lists its 200, 409 and 429 answers in the
  OpenAPI spec.
- `Shadow` only records under the phase 3 patch. The tests of each acting
  path run under `Enforce`. V22 is narrowed to one run, with a known limit
  across runs.
- A tracked memory `replace` onto the text of another entry is now
  refused. The writer key of an entry is held per text, so the edit took
  the writer of the other entry, and a newest-first undo could report
  success with an entry left behind.
- The undo of a tracked memory `replace` whose old text another entry
  now holds gives `Conflict`, and the block is unchanged.
- The effect activity now records the residue and the irreversible
  effects that a tool reports. A reported irreversible effect raises the
  recorded class to `Irreversible`, so the call is no C step. An
  accepted class from an enforced precondition never lowers that floor.
- A post-terminal undo now keeps the remote copies of an unfenced
  `NotLanded` and reads the target again after a timer of
  `READBACK_SECS`, as a live undo does. A late landing is compensated
  inside the undo window.

No migration, no new query and no new `WorkflowEvent` variant.
