## Agent: a startup lint of the reversibility declarations (issue #2992)

Part of epic #2972, phase 0 ("agree the types"). The lint only logs. It
changes no behaviour, startup never fails, and no recorded byte changes.

`AgentHarness::tool` now runs the lint on each app tool, beside the
reserved-name warning. It logs each finding with `tracing`:

- **`undeclared`** (`warn`): the tool declares nothing that the harness can
  read, so it keeps the default `Irreversible` class. A declared `Unknown`
  class is also undeclared. A tool that declares `idempotent()` or
  `retriable()` is declared.
- **`clamped`** (`warn`): the tool declares `Clean` or `Residue` on a basis
  other than `HarnessVerified`. Until phase 3 the harness holds no undo for
  it, so the clamp reads it as `Irreversible`.
- **`unsafe_retriable`** (`error`): the tool declares `retriable()` but not
  `idempotent()`, so the flag reads as `false`.

A built-in whose own sealed `Builtin` marker binds is skipped, because the
declaration table test pins each built-in. A wrapper that forwards the
marker of another tool is linted as an app tool.

New public items in `autumn_harvest_agent::reversibility`: `lint_tool`,
`startup_lint`, `ToolLint`, `Finding` (with `severity` and `code`) and
`Severity`.

Tests: `tests/agent_reversibility.rs` adds
`startup_lint_lists_undeclared_and_unsafe_retriable_tools`,
`the_builtin_set_gives_no_finding`,
`the_harness_logs_each_finding_and_keeps_each_tool` and, with the
`sandbox` feature, `the_startup_lint_skips_each_sandbox_builtin`.
