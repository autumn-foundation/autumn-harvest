## Agent: the call and outcome wire fields of reversibility (issue #2988)

Part of epic #2972, phase 0 ("agree the types"). This change adds wire
types and fields only. No code sets or reads them yet, and no recorded byte
changes. Each later phase first sets its own fields.

`autumn_harvest_agent::reversibility` now holds the call and outcome types
of section 1.3 of `docs/design/DESIGN-2972.md`, as issue #2983 decided
them. Each type derives `Eq`, and the crate root re-exports each one:

- **`RevMode`**: `off`, `shadow`, `enforce` and a catch-all `unknown`.
  `RevMode::rank` gives the order, and `unknown` ranks highest.
- **`RevCall`**: the bound, the scope, the recorded R flag, the speculative
  flag, the mode and the vocab of an opted-in call. Every field is
  required, and an unknown field fails the decode. The bound is a
  `Reversibility`, so no separate class enum ships.
- **`IrreversibleEffect`**: `delivered` with a fixed code, and a catch-all
  `unknown`.
- **`OutcomeKind`**: `no_effect`, `effect`, `unknown`,
  `awaiting_authorization` and a catch-all `other`.
- **`UnknownOutcome`** and **`UnknownCause`**: the cause, the reconcile
  flag and the attempt of an unknown outcome. `UnknownCause` has a
  catch-all `other`.

New fields, each `serde(default)` and omitted when unset:

- `ModelTurn.classes` (a `CallClass` per call) and `ModelTurn.waived`;
- `ToolCallRequest.rev` and `ToolCallRequest.approval`;
- `ToolOutcome.class`, `residue`, `irreversible`, `kind` and `unknown`.

The phase 3 and 4 fields (`precondition`, `undo_intent`, `entry_digest`
and `undo`) are not part of this change. No `AgentStop` variant, no
`WorkflowEvent` variant, no migration, no SQL and no patch id.

Tests: the `reversibility/wire.rs` unit test
`old_call_payloads_decode_and_reencode_unchanged` decodes each tool-call
request, model turn and tool outcome of three recorded histories and
encodes it to the same value. Pinned payloads also encode to the same
bytes. Other unit tests check that each new field is omitted when unset,
that an unknown value decodes to its catch-all, and that a `RevCall` with
a missing or an unknown field fails the decode.
