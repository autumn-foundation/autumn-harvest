## Agent: key the waiver of an imported MCP tool by its entry digest (issue #3058)

Part of epic #2972, phase 4 ("MCP manifest and export hints"). Hub section
1.4 of `docs/design/DESIGN-2972.md` and record section 5.1 of
`docs/design/DESIGN-2972-4-mcp.md`.

**The match.** The model-turn activity now matches a waiver by the live key
of the tool, `reversibility::live_key`.

- An imported tool (`McpTool`) has the `mcp` key of its server, its tool on
  the server and its live entry digest (`McpTool::key`). An `mcp` waiver
  matches only that exact key. An alias keeps the key of its pair.
- Any other tool has the `native` key of its name. A `native` waiver never
  matches an imported tool, whatever name the harness shows.
- A stale pair, a demoted pair and a pair with no manifest entry have no
  live key, so no waiver lowers them. After drift, a waived tool asks
  again. A new pin has a new digest, so a waiver of the old pin voids.
- `Waiver::matches` now takes the live key, and `turn::waived` takes the
  key in place of the name and the `registered` flag.
  `mcp_import::imported` returns the adapter that a tool is.

**Wire shape.** No field is new. Every waiver carries `kind`, so an old
waiver decodes as `native`, as before.

**Determinism.** No `WorkflowEvent` variant, migration, patch id or SQL is
new. The match runs in the model-turn activity, only when the request
carries `rev`. A native waiver keeps the same answer, so a run that
registers no imported tool records the same bytes.

**Tests.** `mcp_import/tests.rs` adds `after_drift_a_waived_tool_asks_again`,
`a_native_waiver_never_matches_an_imported_tool` and
`an_old_waiver_decodes_as_native`.
