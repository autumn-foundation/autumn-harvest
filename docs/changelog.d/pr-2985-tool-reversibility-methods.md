## Agent: the Tool reversibility methods (issue #2985)

Part of epic #2972, phase 0 ("agree the types"). This change adds
declarations only. No gate reads them, and no recorded byte changes.

`Tool` gains five provided methods. Each default keeps the behaviour of
every existing tool, so no app tool needs a change:

- **`reversibility()`**: `Reversibility::Irreversible`.
- **`idempotent()`**: `false`.
- **`retriable()`**: `false`. It counts only together with `idempotent()`.
- **`confinement()`**: `None`. `Confined` is sealed.
- **`builtin()`**: `None`. `Builtin` is sealed, so an app tool that copies
  a built-in name cannot claim built-in trust.

The free function `declared_retriable` reads the effective flag. A tool
that declares `retriable()` without `idempotent()` reads as not retriable.

`FnTool` gains the setters `reversibility`, `idempotent` and `retriable`.
It has no setter for the sealed values.

No new `WorkflowEvent` variant, no migration, no SQL and no patch id.

Tests: the `tool.rs` unit tests
`a_tool_that_declares_nothing_reads_as_irreversible`,
`retriable_without_idempotent_reads_as_not_retriable` and
`a_fn_tool_forwards_its_plain_flags`. A `compile_fail` doc test on
`Tool::builtin` shows that an app tool cannot build the marker.
