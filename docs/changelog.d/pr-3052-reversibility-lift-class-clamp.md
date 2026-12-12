## Agent: lift the class clamp and close the phase 3 gate (issue #3052)

Part of epic #2972, phase 3 ("compensation"). Record sections 1, 5.5, 7, 8
and 10 of `docs/design/DESIGN-2972-3-compensation.md`, and hub sections 1.1
and 6.2 of `docs/design/DESIGN-2972.md`.

**The lift.** Until now the harness read each class below `Irreversible`
as `Irreversible`, unless its basis was `HarnessVerified`. In a run that
passed the `agent_reversibility_compensation` patch, on a worker whose undo
window is above zero, a class below `Irreversible` now counts when the
harness holds the undo or the tool returns `true` from `compensates()`.
Such a call is a C step. A C step with no token is a violation, so the unit
commits or breaches and the tool is demoted.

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
