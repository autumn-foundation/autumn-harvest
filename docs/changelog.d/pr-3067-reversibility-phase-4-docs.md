## Docs: imported MCP tools, and the phase 4 gate (issue #3067)

Part of epic #2972, phase 4 ("MCP manifest and export hints"). Record
sections 9 and 10 of `docs/design/DESIGN-2972-4-mcp.md`, and hub sections
6.1 and 6.2 of `docs/design/DESIGN-2972.md`.

**The guide.** Section 29 of `docs/agent-adapter.md` gains the subsection
"Imported MCP tools (phase 4)". It tells an operator how to connect a
server over an `ImportTransport`, how to pin a manifest entry and how to
prove an inverse. It also covers the filled params, the failure map, drift,
the recorded entry digest, waivers and run demotions. Its two Rust fences
compile under `guide_snippets`.

**The upgrade guide.** The new `docs/upgrading/agent-mcp-import.md` states
the drain before an imported tool runs in an `Enforce` run. Phase 4 adds no
patch id, so the drain is the only guard against an old worker. It lists
each struct literal that breaks (`WorkflowInfo`, `McpWorkflowDescriptor`,
`ModelTurn`, `ToolCallRequest` and `ToolContext`) and each signature that
changes. The upgrading README links it.

**MCP tools page.** `docs/mcp-tools.md` gains a short section on importing
the tools of another MCP server, which links the guide.

**The gate.** The phase 4 record gains a gate walk in section 10. Each case
of the phase 4 rows of section 9 has a row that names its tests. It also
records the V5 revisit of phase 0 and the known limits of the phase. The hub
phase index marks phase 4 `landed`.

No code changes. No `WorkflowEvent` variant, migration, patch id or SQL.

**Tests.** `tests/reversibility_docs.rs` adds four guards:

- `the_phase_4_gate_walk_names_a_test_for_each_case` checks that each case
  of the phase 4 test rows has a row in the gate walk, and that each named
  test exists in its file.
- `the_hub_marks_phase_4_landed_with_its_gate_walk`.
- `the_phase_4_upgrade_guide_states_the_drain_and_the_struct_literals`.
- `the_guide_states_how_to_import_an_mcp_tool`. It reads the refusal codes,
  the undo codes and `MAX_INVERSE_ARGS` from the code.

Run them with `cargo test -p autumn-harvest-agent --features
sqlite,eval,sandbox,postgres --test reversibility_docs`.
