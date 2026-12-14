## Agent: fill the key and precondition params of an imported MCP call (issue #3059)

Part of epic #2972, phase 4 ("MCP manifest and export hints"). Record
section 5.1 of `docs/design/DESIGN-2972-4-mcp.md`.

**The fill.** The adapter of an imported tool (`McpTool`) fills the params
that its manifest entry names as `key_param` and `precondition_param`.

- The key param gets `ToolContext::effect_key`, the forward key of the call.
  Each re-run of the call sends the same key.
- The precondition param gets `ToolContext::precondition` in its wire form.
  A call with no precondition sends no such param. `execute_effect` echoes
  the precondition that it sent. A precondition of an unknown kind is
  refused before the send.
- A call whose model arguments set either param is refused before the send,
  whatever the value, a null included. The refusal is `ErrorKind::Refused`.
- The model does not see either param: `input_schema` drops them from
  `properties` and `required`.
- The fill reads the entry while the pair is stale or demoted too. It grants
  nothing, so a drift never lets the model aim the call.
- The fill and the refusal hold in every mode, `Off` included. They make the
  call of the adapter, and an imported tool is new surface.
- The new module `mcp_import::fill` exports `fill`, `model_schema`,
  `Filled` and `FillError`.

**Determinism.** No `WorkflowEvent` variant, migration, patch id, SQL or
stored shape is new. The fill runs inside the tool, after the request is
recorded. A run that registers no imported tool records the same bytes.

**Tests.** `mcp_import/tests.rs` adds
`a_model_value_for_a_key_param_is_refused`,
`a_model_value_for_a_precondition_param_is_refused`,
`the_harness_fills_the_key_param`, `the_harness_fills_the_precondition_param`,
`the_model_does_not_see_a_filled_param` and
`the_activity_fills_the_key_in_every_mode`.
