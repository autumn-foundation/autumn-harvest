## Agent: add the reversibility types (issue #2984)

Part of epic #2972, phase 0 ("agree the types"). This change adds types
only. No runtime path reads them, and no recorded byte changes.

What shipped, in the new module `autumn_harvest_agent::reversibility`:

- **`Reversibility`**: `Clean`, `Residue`, `Irreversible` and the
  catch-all `Unknown`. It is a bare snake_case string on the wire.
  `Reversibility::rank` gives the order, and `Unknown` ranks as top. No
  wire enum derives `Ord` or `Default`.
- **`Basis`**: `HarnessVerified`, `CapabilityDerived`,
  `Probed { evidence }`, `Declared` and the catch-all `Unknown`, tagged on
  `kind`. `Basis::trust_rank` gives the trust order
  `HarnessVerified < CapabilityDerived < Probed < Declared`, with
  `Unknown` as the least trusted.
- **`CallClass`**: `scope`, `class`, `basis`, `retriable`, `confined` and
  `declared`. A missing `retriable` decodes as `false`, which reads as P.
  `declared` is omitted when unset, and a missing one decodes as `None`.
  `scope` stays the strict `ToolEffect`.
- **`Residue`**: five kinds tagged on `kind`, each with a fixed `code`,
  and the catch-all `Unknown`. `Residue::code` reads the code.
- **`Confined` and `Builtin`**: sealed markers with a private field.
  Outside code cannot build them. Issue #2990 adds their crate-private
  constructors.
- **`Role`** (`Local`, `C`, `R`, `P`) and **`Phase`** (`Open`,
  `Committed`, `Breached`), with no serde, for the pure kernel.

Each type derives `Eq`. The crate root re-exports `Reversibility`,
`Basis`, `CallClass`, `Residue`, `Confined` and `Builtin`.

No new `WorkflowEvent` variant, no migration, no SQL and no patch id.

Tests: the unit tests in `reversibility/mod.rs` cover the catch-all decode
(`unknown_values_decode_to_their_catch_all`), the class order and the
basis trust order, the wire shape and round trip of each known value, the
omitted `declared` field, the default of `retriable` and the strict scope.
A `compile_fail` doc test on each marker shows that outside code cannot
build it.
