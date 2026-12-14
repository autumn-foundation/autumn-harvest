## Agent: the adapter tool of an imported MCP tool (issue #3056)

Part of epic #2972, phase 4 ("MCP manifest and export hints"). Record
sections 3, 5.1 and 8 of `docs/design/DESIGN-2972-4-mcp.md`.

**The adapter.** `autumn_harvest_agent::mcp_import::McpTool` is the `Tool`
of one `(server, tool)` pair. `McpTool::new` builds it from a `Listing` of
the server and the operator `Manifest`. Register it with
`AgentHarness::tool`. Each call goes to the server through its
`McpImportClient`, under the deadline and the cancel of the tool call.
`with_name` gives the model another name when two servers list one name.
The server still gets its own tool name.

**No entry fails closed (criterion 8).** An imported tool with no
manifest entry is `(External, Irreversible)`, not retriable, with
`idempotent()` and `reconciles()` false. Its basis is `Declared`. Under
`Enforce` the reversibility table asks for each call. A server hint cannot
lower it: `readOnlyHint: true` still gates as top, and
`idempotentHint: true` sets no flag.

**An entry sets the class.** An entry applies only when the live forward
definition, and the inverse definition of an entry with an inverse, match
their pins. A definition off its pin applies no entry, and `pin_error`
says why. An entry that applies sets the scope, the class and the
`idempotent`, `retriable` and `reconciles` flags.

- The class is `Residue` at best, because MCP is never `Clean` (O25). A
  `Residue` grant with no inverse is `Irreversible`. The adapter does not
  compensate yet, so the recorder keeps the bound at `Irreversible` and the
  grant in `declared`.
- A server hint only raises the scope: `openWorldHint: true` to
  `External`, and `readOnlyHint: false` or `destructiveHint: true` to
  `Write`. A missing hint raises nothing.
- The adapter type is the sealed pinned value. `declared_class` reads an
  adapter whose entry applies as a trusted basis for R (hub section 1.5).
  So a pinned `retriable` and `idempotent` call records
  `CallClass.retriable`. A wrapper that forwards the adapter is another
  type and records nothing.

**Speculative runs.** Under `Enforce` a draw or a probe refuses each
imported tool, a pinned `ReadOnly` entry included. The speculative rule
admits only a `HarnessVerified` `Clean` call, and an imported tool is never
either. The phase 4 record holds this gap.

**Determinism.** No `WorkflowEvent` variant, migration, patch id or SQL is
new. No stored shape changes. A run that registers no imported tool
derives each class as before, so it records the same bytes.

**Tests.** `mcp_import/tests.rs` covers the adapter against `FakeServer`,
starting with `a_missing_entry_fails_closed`. It also covers a hint with
no entry, the idempotent hint, a raised scope, the `Clean` cap, the R
basis and its wrapper, a definition off its pin, the speculative rule, the
call path, and the bounds on the description and the schema.
