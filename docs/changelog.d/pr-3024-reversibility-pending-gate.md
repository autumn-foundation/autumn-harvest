## Agent: gate the next call of a tool with an unresolved outcome (issue #3024)

Part of epic #2972, phase 2 ("the unknown outcome"), section 5.5 of
`docs/design/DESIGN-2972-2-unknown-outcome.md` and R6. The model can call a
timed-out tool again under a new call id. Under `Enforce` that call now
needs a person.

- Under `Enforce` and the phase 2 patch, a call whose merged outcome stays
  `unknown` adds an entry for its tool to the run tree. The kernel
  `fold_pending` (V16) keeps at most 4 entries per tool. A fifth sets a
  sticky overflow flag.
- New public API: `reversibility::reconcile_signal`, which builds
  `tool_reconcile:{round}:{position}:{call_id}`, and the signal payload
  `ReconcileAnswer { verdict, answered_by }` with `ReconcileVerdict`
  `landed`, `not_landed` or `clear_all`. Both types are also at the crate
  root.
- Before it decides the next call of the tool, the workflow drains the
  signal of each entry. `landed` and `not_landed` lift their own entry. An
  unreadable payload lifts nothing. Only `clear_all` lifts the overflow
  flag.
- With an entry left, the kernel `gate` (V14) makes an Allow or an Ask an
  approval wait, and a probe refuses at once. The notice reason names the
  signal. An approval releases one call and never lifts an entry.
- A person's `not_landed` and an operator `clear_all` apply no fence, so
  the next call of the tool still asks once.

There is no new `WorkflowEvent` variant, no migration, no SQL and no new
patch id. Under `Off` and `Shadow` nothing is added, drained or gated, so a
run with no opt-in records the same bytes as before. `Enforce` stays refused
until #3031. Tests: `tests/agent_reversibility.rs`, module `pending_gate`,
covers a timeout in an attended and an unattended run, reconcile results in
turn, five unknowns with four answers, and a person's `not_landed`, each
with a strict replay. The unit tests of `reversibility/pending.rs` cover the
fold, the drain, the answer decode and the decision, a probe included.
