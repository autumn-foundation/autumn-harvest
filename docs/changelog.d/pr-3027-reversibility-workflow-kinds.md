## Agent: the workflow sets the kind of its own outcomes, and an interrupted call is unknown (issue #3027)

Part of epic #2972, phase 2 ("the unknown outcome"), sections 5.4 and 5.5
of `docs/design/DESIGN-2972-2-unknown-outcome.md`. An interrupt can cancel
an `interruptible` call that is half done (P4). The workflow gave no kind
to such a call, nor to the other outcomes that it makes itself.

- In a run that passed the `agent_reversibility_unknown` patch, a policy
  Deny, a rejection, an approval timeout, an unreadable decision, a probe
  refusal, an interrupted approval wait, a refused authorization and an
  interrupted connect wait are `no_effect`.
- A tool that the workflow runs is `effect` when it acts and `no_effect`
  when it refuses. An inline delegation whose child does not complete, and
  a sweep whose child fails, are `unknown`. The fold and the `unknown`
  counters read the kind of a failed sweep.
- An interrupted call is `unknown` with the cause `interrupted`. It is
  `no_effect` when the turn recorded it as confined or as a trusted read.
  It folds as P for a shared call. Under `Enforce` it adds a pending entry,
  so the next call of the tool asks.

No history records these outcomes, and a run without the patch keeps the
rule of phase 1, so every history replays strictly. There is no new
`WorkflowEvent` variant, no migration, no SQL and no new patch id.
`Enforce` stays refused until #3031. Tests: `tests/agent_reversibility.rs`
(module `interrupted_calls`, with a strict replay of each run) and the unit
tests of `workflow.rs`, `reversibility/made.rs` and
`reversibility/landing.rs`.
