## Agent: the tool-call activity sets the outcome kind of an opted-in call (issue #3017)

Part of epic #2972, phase 2 ("the unknown outcome"). Section 5.4 of
`docs/design/DESIGN-2972-2-unknown-outcome.md` names the bases.

The tool-call activity now sets `ToolOutcome.kind` on each outcome of a
request that carries `rev`. It sets `ToolOutcome.unknown` when the kind is
`Unknown`. It reads the kind with `kernel::classify_outcome`:

- A harness refusal before dispatch is `NoEffect`. That covers the mandate,
  an unknown tool, a probe, the read-only rule, the effect set, the labels,
  a missing skill and the re-check. A refused authorization request is
  `NoEffect` too.
- Any failure of a confined tool, or of a trusted read, is `NoEffect`. A
  trusted read is a `ReadOnly` call with the basis `HarnessVerified`.
- `ErrorKind::Refused` from a compiled-in tool is `NoEffect`. Every tool
  that a harness holds today is compiled in. Issue #3060 adds the imported
  tool, whose refusal is `Unknown`.
- Any other tool error is `Unknown` with the cause `tool_error`. A time-out
  is `Unknown` with the cause `timeout`. `reconcilable` is
  `Tool::reconciles`, and `attempt` is `ToolContext::attempt`.
- A result is `Effect`, and an authorization request is
  `AwaitingAuthorization`.
- The read-only refusal and the save cap drop a change after a result. That
  is `NoEffect` for a confined tool or a trusted read, and `Effect` for any
  other tool.

The kind and its facts fit under the result cap. The content is cut first.
A cap too small for them drops the class, then the kind. The opted-in
outcome keeps the error flag, the authorization request and the head of an
outcome with no `rev`.

A request with no `rev` gets no kind, so a run that does not opt in records
the same bytes as before. No workflow code reads the kind yet. Issue #3022
reads it behind the `agent_reversibility_unknown` patch.
