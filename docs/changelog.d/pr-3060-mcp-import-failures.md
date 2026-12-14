## Agent: classify the failure of an imported MCP tool as unknown (issue #3060)

Part of epic #2972, phase 4 ("MCP manifest and export hints"). Record
section 5.1 of `docs/design/DESIGN-2972-4-mcp.md`, and section 5.4 and R8 of
`docs/design/DESIGN-2972-2-unknown-outcome.md`.

**The failure map.** The adapter of an imported tool (`McpTool`) maps each
JSON-RPC error of the server and each `isError` result to
`ErrorKind::Tool`. The call may have acted, so an opted-in call records the
kind `Unknown`.

- Only an entry that applies and sets `trusts_refusal` reads a code of
  `mcp_import::REFUSAL_CODES` as `ErrorKind::Refused`. These are the parse
  error, the invalid request, the unknown method and the invalid params.
  Any other code and an `isError` result stay `Tool` under every entry.
- A stale or demoted pair applies no entry, so it trusts no refusal.
- A refusal that the adapter makes before the send stays `Refused`. It
  carries a sealed mark, so the harness records `NoEffect` for it on a
  first start. After an earlier start, that start may have sent the call,
  so each refusal of an imported tool is a refused re-run (`Unknown`,
  cause `rerun`).

**The imported-origin marker.** The classifier reads the concrete adapter
type as the sealed marker of an imported tool. A `Refused` of an imported
tool is basis 4 only with the mark of a refusal before the send, or with an
entry that trusts a refusal. Otherwise it is `Unknown`. A wrapper that
forwards an adapter is compiled-in code, so its refusal stays basis 4. An
imported `ReadOnly` entry is not a trusted read, so its failure is
`Unknown`.

**Authorization before the send (R8).** `ImportTransport` gains the
provided method `authorization`. The adapter asks it before each send, with
the principal of the call. A request from it parks the call, as a
compiled-in tool does, and nothing reaches the server. An answer of the
server that asks for an authorization is a failure after the send, so it is
`ErrorKind::Tool` and an unknown outcome. `McpImportClient::authorization`
bounds the check by the deadline and the cancel of the call.

**Determinism.** No `WorkflowEvent` variant, migration, patch id, SQL or
stored shape is new. A tool that is not an adapter keeps basis 4 as before.
A run that registers no imported tool records the same bytes.

**Tests.** `mcp_import/tests.rs` adds
`a_server_error_maps_to_tool_not_refused`,
`an_entry_that_trusts_refusal_maps_a_rejected_request_to_refused`,
`a_refusal_before_the_send_has_no_effect`,
`an_imported_read_only_failure_is_unknown` and
`a_late_authorization_is_a_tool_error`.
