## Agent: the client of an imported MCP server (issue #3055)

Part of epic #2972, phase 4 ("MCP manifest and export hints"). Record
sections 2 and 5.1 of `docs/design/DESIGN-2972-4-mcp.md`.

**The client.** `autumn_harvest_agent::mcp_import::McpImportClient` lists
and calls the tools of one MCP server. An `ImportTransport` carries each
JSON-RPC request, in the shape of `remote_task::RemoteTaskTransport`. The
transport resolves the server name and owns the connection, the session
and the headers. So the client holds no network code, and its tests run
against an in-process server. Only an activity calls the client, so replay
never reaches a server.

- `list_tools` follows each `nextCursor` inside one deadline. It returns a
  `Listing` of raw definitions, keyed by tool name, so a pin check hashes
  what the server sent. It refuses a listing that names one tool twice, a
  tool with no name, a repeated cursor, more than `MAX_LIST_PAGES` pages
  and more than `MAX_LISTED_TOOLS` tools.
- `call_tool` sends plain `tools/call` params: the protocol version in
  `_meta`, and no task capability and no start key. It reuses
  `remote_task::mcp::parse_tools_call_result`. A result with
  `isError: true` comes back whole in `CallResult`.
- `notifications/tools/list_changed` reaches the client through
  `ListChanges::observe`, a count that never goes back. A listing records
  the count before its first page. `tools` keeps the last listing until a
  change comes after it, then lists again. A change during a listing
  leaves that listing stale.

**Faults are never a success.** A transport fault after the send, a
timeout, a cancel, and an answer that is not a plain tool result are each
`ImportError::Unknown`. A task handle, an `isError` that is not a bool and
a `content` that is not an array are malformed. A JSON-RPC error is
`ImportError::Server`, and its untrusted text is cut to `MAX_ERROR_TEXT`
bytes. Each of them converts to `ErrorKind::Tool`, never to `Refused` and
never retryable. Only `ImportError::NotSent` is known to have done
nothing: arguments that are not an object, a past deadline or a fired
cancel before the send. It converts to `ErrorKind::Refused`.

**Deadlines.** `Bounds::of` takes the deadline and the cancel of a tool
call. A request ends at its deadline with no grace after it, and a cancel
ends it at once. A request with no deadline ends at the client timeout,
`DEFAULT_TIMEOUT` (one minute).

**Determinism.** No `WorkflowEvent` variant, migration, patch id or SQL is
new. Nothing calls the client yet. The adapter tool (#3056) and drift
(#3057) consume it. A run that registers no imported tool records the
same bytes.

**Tests.** `mcp_import/tests.rs` covers the client against `FakeServer`,
an in-process server, starting with
`a_fake_server_lists_and_calls_one_tool`. It also covers paging, an endless
or duplicate listing, `isError`, a transport fault, a malformed result, a
server error, `list_changed` before and during a listing, and the deadline,
cancel and client timeout under paused time. A call that cannot start
sends nothing.
