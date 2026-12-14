## Plugin: guard the export hint gap of the MCP workflow-tool route (issue #3066)

Part of epic #2972, phase 4 ("MCP manifest and export hints"). Record
sections 5.2 and 11 of `docs/design/DESIGN-2972-4-mcp.md`.

**Decision.** #3053 chose option C. The MCP Tasks route emits the export
hints (#3065). The workflow-tool route on `/mcp` emits none, because
autumn-web 0.12.0 builds its annotations and its route API carries no hint
field. Each `start_{wf}` there carries `title` and `readOnlyHint: false`
only. MCP reads a missing `destructiveHint` as true and a missing
`idempotentHint` as false, so the gap fails safe.

**Change.** No plugin code changes. The new test
`a_workflow_tool_with_no_class_is_destructive` in `mcp_tools_http_tests.rs`
asserts the gap per key. It lists five hinted workflows beside one with no
declaration: a class only, `additive_only`, `idempotent`, all three
together, and explicit `= false` flags. Each `start_{wf}` must carry
`readOnlyHint: false` and no `destructiveHint`, `idempotentHint` or class
key. No tool on the route may carry the `_meta` key
`io.autumn-harvest/reversibility`. So a dependency bump that emits a hint
turns the test red. The later step (option A) then replaces the absence
check with the Tasks route assertions.

No `WorkflowEvent` variant, migration, patch id, SQL, OpenAPI or route
change. Replay and history are untouched.

**Docs.** The "Export hints (issue #3065)" block of `docs/mcp-tools.md`
names the test. Record section 5.2 has an "As built (#3066)" block.

**Tests.** `cargo test -p autumn-harvest-plugin --features
mcp,unified-dag-execution --test mcp_tools_http_tests`. A mutation that
sends each start tool as a `DELETE` doc turned the new case red on
`destructiveHint`.
