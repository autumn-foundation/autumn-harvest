## Agent: the unknown-outcome kernel and its Verus proofs (issue #3013)

Part of epic #2972, phase 2 ("the unknown outcome"). Section 7 of
`docs/design/DESIGN-2972-2-unknown-outcome.md` states V11 to V16. This
change adds the pure rules. Later phase 2 tickets wire them into the
tool-call activity and the workflow.

New in `reversibility::kernel`:

- `may_execute(earlier_starts, confined, read_only_trusted, idempotent)`:
  the re-run guard. A tool that started before runs again only when it is
  confined, a trusted read or idempotent (V11).
- `CallPath` and `classify_outcome`: the outcome kind of a call from how it
  ended. Only five bases give `NoEffect`. The authorization arm is never
  `Unknown`. The post-execute discard, the read-only refusal or the save
  cap after `execute`, is `NoEffect` for a tool that the harness holds and
  `Effect` otherwise (V12).
- `Verdict` and `merge`: the kind after a reconcile. `NoEffect` comes only
  from `NotLanded`, and `Effect` only from `Landed` (V15).
- `gate(decision, pending, probe)`: the pending gate. A pending tool asks,
  and refuses at once in a probe. Deny stays Deny (V14).
- `PendingTool`, `PendingEvent`, `MAX_PENDING`, `pends`, `gates` and
  `fold_pending`: the pending state of one tool. It keeps at most four
  entries and a sticky overflow flag that only `ClearAll` clears. A
  person's `NotLanded` or a `ClearAll` sets `ask_once`, so the next call
  asks once. Only an approval clears it, and an approval never removes an
  entry (V16).

`formal/verus/src/agent_reversibility.rs` proves V11 to V16 for every
input, with a copy of each function that equals its body. V13 restates the
authorization bound of `agent_authorization.rs` beside the re-run guard.
`formal/verus/contracts.txt` and `docs/testing/formal-methods.md` list the
new items.

No code calls the new functions yet. So no run records new bytes, and
there is no new `WorkflowEvent` variant, migration, SQL or patch id.

Tests: `reversibility/kernel.rs` module `unknown_tests`, with
`may_execute_refuses_a_rerun_of_a_plain_write`, one test per `NoEffect`
basis, a sweep of the whole input space of `classify_outcome`, `merge` and
`gate`, and the fold cases of the record.
