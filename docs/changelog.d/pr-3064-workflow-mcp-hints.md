## Macros: declare the MCP export hints of a workflow (issue #3064)

Part of epic #2972, phase 4 ("MCP manifest and export hints"). Record
sections 5.2 and 10 of `docs/design/DESIGN-2972-4-mcp.md`.

**The arguments.** `#[workflow(mcp)]` takes three new optional arguments
that describe its `start_{wf}` tool:

- `reversibility = "clean" | "residue" | "irreversible"` declares the class
  of the workflow. The plugin will publish it under the vendor `_meta` key
  `io.autumn-harvest/reversibility`. The class sets no hint.
- `additive_only` (bare, or `= true` / `= false`) declares that a start
  never overwrites or deletes existing data. Only this argument will set
  `destructiveHint: false`.
- `idempotent` (bare, or `= true` / `= false`) declares that a repeated
  start with the same input has no effect beyond the first start. Only this
  argument will set `idempotentHint: true`.

The macro refuses each argument without `mcp`, a second copy of an
argument, a class outside the three (`unknown` included) and a flag value
that is not a boolean literal. The unsupported-attribute message lists the
three arguments.

**The carrier.** New core types `autumn_harvest::McpHints` and
`autumn_harvest::McpReversibility` (module `mcp_hints`). `WorkflowInfo` has
a new field `mcp_hints: McpHints`, with `McpHints::DEFAULT`, the const
builders `McpHints::with_reversibility`, `with_additive_only` and
`with_idempotent`, and the `WorkflowInfo::with_mcp_hints` builder. `Debug`
prints the field. The `#[dag]` shadow `WorkflowInfo` sets the default.

**No behaviour change.** The core crate never reads the hints. No route
publishes them yet: #3065 adds them to the MCP Tasks route. No
`WorkflowEvent` variant, migration, patch id, SQL or wire shape is new.
`GET /workflows/registered` is unchanged.

**Migration note.** A `WorkflowInfo { .. }` struct literal outside the macro
must add `mcp_hints: McpHints::DEFAULT`. Every literal in the workspace now
does.

**Tests.** `tests/compile_fail/workflow_unsupported_attribute.stderr` lists
the arguments. New compile-fail cases: `workflow_mcp_hint_without_mcp`,
`workflow_mcp_bad_reversibility`, `workflow_mcp_bad_hint_flag` and
`workflow_mcp_duplicate_hint`. `macros_workflow.rs` checks each argument,
the default and the builder. `mcp_hints.rs` unit tests check the default,
the builders and the wire names.
