## Agent: the pure unit kernel of the pivot rule (issue #2987)

Part of epic #2972, phase 0 ("agree the types"). This change adds pure
functions and their proofs only. No runtime path calls them yet, and no
recorded byte changes. Phase 1 holds the unit state in `Tree` and wires
the pivot rule.

`autumn_harvest_agent::reversibility::kernel` now also holds the rules of
section 1.5 of `docs/design/DESIGN-2972.md`. Each function is `const` and
does no I/O:

- **`role`**: Local, C, R or P from the scope, the class, the basis, the
  sealed confinement and the recorded R flag. The class goes through the
  clamp first. `role_of` reads a recorded `CallClass`, and an unknown tool
  is P.
- **`trusted_retriable`**: the recorded R flag. It holds only for a listed
  built-in that declares it, so an app tool is never R.
- **`pivot_gate`**, **`advance`** and **`opened`**: the phase machine. An
  approval of its Ask opens the next unit.
- **`outcome_role`**: the role of the merged outcome. `Landed` names the
  three cases that the kernel reads.
- **`violated`**, **`violate`** and **`settle`**: a violation, and the
  phase after the outcome and the violation. No input lowers the phase.
- **`strike`**, **`record`** and **`open_unit`**: a `Ledger` of the unit
  number, the phase and the cumulative violation count. A boundary keeps
  the count, and the count saturates.

`formal/verus/src/agent_reversibility.rs` proves V5 and V6 of the phase 0
record. Each copy carries a `// mirror:` marker, and
`formal/verus/contracts.txt` holds the new contracts. The gate reads the
bound role, but the phase moves on the outcome role, which can sit below
the bound. So the V5 model composes `outcome_role`, `violated` and
`settle`. After a step of a unit lands as P or R, or breaks its bound,
each later shared step of that unit has bound R. A later step that lands
as P breaks its bound. The demotion clause of V6 waits for phase 1, which
first stores a demotion.

No new `Tree` field, no `AgentStop` variant, no `WorkflowEvent` variant,
no migration, no SQL and no patch id.

Tests: the `kernel.rs` unit test
`unit_functions_over_their_full_input_space` checks each unit function
against the hub tables. A fold checks that every honest role sequence up to
length 7 makes units that match `C* P? R*`, and that each boundary is
needed. A second fold checks V5 over every composed step sequence up to
length 3. Other unit tests check that an app `retriable()` call is P, that a
waived `External` call after a pivot still asks, that a violation only
raises the phase, and that the count crosses every boundary.
`cargo xtask check verus-proofs` and the guard suite
`verus_proofs_coverage.rs` pass.
