## Agent: the pure reversibility gate kernel (issue #2986)

Part of epic #2972, phase 0 ("agree the types"). This change adds a pure
kernel and its proofs only. No runtime path calls it yet, and no recorded
byte changes. Issue #2999 wires the table into `decide_calls`.

`autumn_harvest_agent::reversibility::kernel` holds the rules of section
1.4 of `docs/design/DESIGN-2972.md`. Each function is `const` and does no
I/O:

- **`leq` and `join`**: the product order of the scope ladder and the
  class chain, over `Cell { scope, class }`. It is a lattice and not total.
- **`clamp`**: until phase 3, a basis other than `HarnessVerified` reads
  as `Irreversible`. The clamp never lowers a class. `verified` reads the
  basis.
- **`gated`**: the gated cell. A `ReadOnly` scope above `Clean` reads as
  `Internal`. An unknown tool and an `Unknown` class read as `Gated::Top`.
  `gated_class` reads a recorded `CallClass`.
- **`table`**: the 4 by 3 policy table, total over every cell.
- **`cell_gate`**: the modifiers. A waiver lowers Ask to Allow on a known
  cell. `attended` lowers Ask to Allow in the `Clean` and `Residue` rows
  only. An operator Deny is absolute, and no modifier lowers Deny.
- **`final_gate`**: the strictest of the cell, the app layers, the
  speculative rule, the pivot rule and the pending gate.

`formal/verus/src/agent_reversibility.rs` proves V1 to V4 of the phase 0
record. Each copy carries a `// mirror:` marker, and
`formal/verus/contracts.txt` holds the new contracts.

No new `WorkflowEvent` variant, no migration, no SQL and no patch id.

Tests: the `kernel.rs` unit test
`gate_functions_over_their_full_input_space` checks each of the 512 gate
inputs against the hub table. Other unit tests check the lattice laws, the
monotonicity over every pair of inputs, the modifiers, the `ReadOnly` fold,
the top cell and the final rule. `cargo xtask check verus-proofs` and the
guard suite `verus_proofs_coverage.rs` pass.
