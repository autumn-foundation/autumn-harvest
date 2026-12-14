## Plugin: publish the export hints of a workflow on the MCP Tasks route (issue #3065)

Part of epic #2972, phase 4 ("MCP manifest and export hints"). Record
sections 5.2 and 10 of `docs/design/DESIGN-2972-4-mcp.md`.

**The hints.** Each `start_{wf}` tool in the `tools/list` result of the MCP
Tasks route (`mcp_tasks()`) now carries three literal annotations, set from
the `#[workflow(mcp)]` arguments of #3064:

- `readOnlyHint: false` always.
- `destructiveHint: true`, unless the workflow declares `additive_only`.
- `idempotentHint: false`, unless the workflow declares `idempotent`.

A declared `reversibility` class adds `_meta` with the vendor key
`io.autumn-harvest/reversibility` (new constant
`mcp_tasks::REVERSIBILITY_META`) and the wire name `clean`, `residue` or
`irreversible`. The class sets neither hint, because no analyser proves it.
A tool with no class sends no `_meta` object. Before this change the route
sent `readOnlyHint: false` only.

**The carrier.** `McpWorkflowDescriptor` has a new public field
`mcp_hints: McpHints`. `collect_descriptors` fills it from
`WorkflowInfo::mcp_hints`. A DAG descriptor always carries
`McpHints::DEFAULT`.

**Scope.** The workflow-tool route on `/mcp` is unchanged: autumn-web
0.11.0 builds its annotations, so each `start_{wf}` there still carries
`title` and `readOnlyHint: false` only. MCP reads that as destructive and
not idempotent, so the gap fails safe. #3066 asserts it. No
`WorkflowEvent` variant, migration, patch id, SQL or OpenAPI change.

**Migration note.** A `McpWorkflowDescriptor { .. }` struct literal outside
the plugin must add `mcp_hints: McpHints::DEFAULT`.

**Docs.** `docs/mcp-tools.md` has a new "Export hints (issue #3065)" block
in its Tasks section. Its Annotations bullet now names autumn-web 0.11.0
and links the Tasks route.

**Tests.** `mcp_tasks_http_tests.rs`: `a_start_tool_with_no_class_is_destructive`,
`a_declared_class_sets_only_the_meta_key`,
`only_additive_only_clears_the_destructive_hint`,
`only_idempotent_sets_the_idempotent_hint` and
`all_three_declarations_compose`. The `mcp_tools` unit test
`collect_descriptors_carries_the_mcp_hints_and_not_for_a_dag` checks the
descriptor.
