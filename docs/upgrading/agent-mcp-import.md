# Upgrading: imported MCP tools and export hints

Phase 4 of issue #2972 lets an agent call the tools of another MCP server,
and lets a workflow publish its class to MCP clients.
[`DESIGN-2972-4-mcp.md`](../design/DESIGN-2972-4-mcp.md) holds the design.
Each change of the phase that an app can see has its own section here.
Read the first section before you register an imported tool. The phase
ships in 0.12.0. Read this guide with the
[0.12.0 upgrade guide](0.12.0.md).

Phase 4 adds no `WorkflowEvent` variant, no migration and no patch id. A
run that registers no imported tool records the same bytes as before. The
manifest of imported tools lives in operator config, with no database
table.

## Drain before an imported tool in an `Enforce` run

Phase 4 adds no new patch id. So no patch keeps an old worker away from a
history that holds an imported call. The
[hub drain precondition](../design/DESIGN-2972.md#23-drain-precondition-and-old-workers)
is the rule for every phase of issue #2972. In phase 4 it reads:

1. Deploy this release to every worker of the agent workflows, on Postgres
   and on SQLite.
2. Wait until no worker of the previous release runs.
3. Register the imported tools, then raise a ceiling to `Enforce` only from
   the `Shadow` counters of that agent kind.

The order matters because a run where phase 3 acts records the entry digest
of each imported call. The workflow copies it into
`ToolCallRequest.entry_digest`, and the call runs on `agent_tool_effect`.
`agent_tool_reconcile` passes it to the tool too. A worker of the previous
release drops the unknown field, so it runs the call with no digest check.

A `Shadow` run and a run with no opt-in record no digest. Their imported
calls take the plain route. A run with no opt-in has no reversibility gate.
A `Shadow` run records the class of a pinned entry that applies, and the
top cell for a tool with no entry that applies. `Shadow` only counts, and
changes no decision.

## Imported tools need a transport and a manifest

Section 29 of the
[agent guide](../agent-adapter.md#imported-mcp-tools-phase-4) shows how to
connect a server and pin an entry.

- Phase 4 ships no network transport. Implement `ImportTransport` for the
  servers that you import. It passes each
  `notifications/tools/list_changed` to `ListChanges::observe`, and it
  calls `ListChanges::session_started` at each new session.
- An imported tool with no entry is `(External, Irreversible)`. Under
  `Enforce` the table asks for each call. Pin an entry to lower it.
- Compute each pin with `mcp_import::canonical::definition_digest`.
- A demoted pair lives in the memory of the client. A restart forgets it,
  and the first list after the restart checks each pin again. Each worker
  holds its own set. A changed definition demotes the pair on each worker
  that lists it. A failed, mismatched or unconfirmed undo demotes the pair
  only on the worker that ran the undo.
- A schema of the server over 16 KiB reaches the model as an open object,
  as the description is cut at 4096 bytes.

## Export hints of a workflow

`#[workflow(mcp)]` takes three optional arguments:
`reversibility = "residue"` (or `"clean"` or `"irreversible"`),
`additive_only` and `idempotent`. The MCP Tasks route publishes them on
each `start_{wf}` tool. With no argument, a start tool there now carries
`destructiveHint: true` and `idempotentHint: false` beside
`readOnlyHint: false`. A declared class adds the `_meta` key
`io.autumn-harvest/reversibility`. A client that read a missing hint as
destructive sees the same meaning. The workflow-tool route on `/mcp` emits
no new hint. [The export hints](../mcp-tools.md#export-hints-issue-3065)
list each field.

## Struct literals that break

Each new wire field takes a serde default and is omitted when unset, so an
old payload decodes and keeps its bytes. A struct literal of these types
outside its crate must add the new field, or end with `..`:

- `WorkflowInfo`: `mcp_hints`. Use `McpHints::DEFAULT` for a workflow that
  declares nothing.
- `McpWorkflowDescriptor`: `mcp_hints`.
- `ModelTurn`: `entry_digests`.
- `ToolCallRequest`: `entry_digest`.
- `ToolContext`: `entry_digest`. Use `ToolContext::new`.

## Signatures that change

- `Waiver::matches` takes the live key of the tool, not its name. Build
  the key with `reversibility::live_key`, or with `native_key` for a
  compiled-in tool.
- `ImportTransport` gains the provided method `authorization`. Its default
  asks for nothing.
