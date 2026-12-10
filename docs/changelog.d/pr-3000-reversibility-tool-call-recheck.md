## Agent: re-check the class of each opted-in tool call in its activity (issue #3000)

Part of epic #2972, phase 1 ("Shadow"). The decision and the call can run
on workers with different tools. So the tool-call activity of an opted-in
run reads the class of the tool again, compares it with the bound that the
gate read, and records it on the outcome. Under `Shadow` every call runs as
before. A run with no opt-in sends no reversibility input and keeps its
bytes.

- **The request.** The workflow sets `ToolCallRequest.rev` only when the
  effective mode is not `Off`. It carries the class that the turn recorded
  as the bound, with its scope and its R eligibility. It also carries the
  mode, the vocab and whether the run is a draw or a probe. A call of a turn
  with no classes gets the bound `Unknown`.
- **The live class.** The activity computes the class of the resolved tool
  with the clamps of the model-turn activity, the vocab clamp `emit`
  included (R13). It sets `ToolOutcome.class` on each outcome once the tool
  resolves, a refusal and an error included. A mandate refusal and an
  unknown tool come before the tool resolves, so they record no class.
  `residue` and `irreversible` stay empty until phase 3.
- **The re-check.** The new kernel function `exceeds` is true when the
  live cell is not at or below the bound cell, or when the bound has R
  eligibility and the live call does not. Under `Enforce` the activity
  refuses such a call before `execute`, and the text ends "call the tool
  again". It also refuses a bound that is `Unknown` or outside the vocab.
  The refusal records the live class, so the workflow can count it as a
  violation (#2995).
- **Shadow.** Under `Shadow`, and under a request mode that this binary
  does not know, the call runs. Its outcome records the live class, so any
  excess over the bound is in the history. Issue #3005 counts it.
- **Verus.** `formal/verus/src/agent_reversibility.rs` holds a copy of
  `exceeds` and proves two theorems:
  `theorem_a_call_that_passes_the_recheck_stays_within_its_bound` and
  `theorem_the_recheck_is_monotone_in_the_live_class`.

Phase 1 still refuses an `Enforce` ceiling, so the `Enforce` refusal runs
in unit tests and through the public `tool_call` activity only. No new
`WorkflowEvent` variant, no new writer of `harvest_events`, no migration
and no SQL. The only new bytes are the `rev` field of an opted-in tool-call
request and the `class` of its recorded outcome. Phase 1 has not shipped,
so no recorded opted-in history holds a tool-call request without `rev`.

The class makes an outcome larger, so the activity fits the outcome again
after it adds the class. An outcome that fits keeps its bytes. Otherwise
the content is cut until the outcome fits the result cap. Without the cut
the engine rejects the result, and `Shadow` changes the run. A cap too
small for the class drops the class, so the outcome counts as
unclassified.

Tests: kernel and `call` module unit tests check `exceeds` over its whole
input space and the `Enforce` refusal. `tests/agent_reversibility.rs`
checks the activity: a `Shadow` call above its bound runs and records the
live class, an `Enforce` call above its bound never runs, an unreadable
bound refuses under `Enforce` and runs under `Shadow`, a refusal records the
class, and a request with no `rev` keeps its bytes. A `Shadow` `agent_loop`
run on SQLite records the bound on each tool-call input and the live class
on each output, and replays strictly.
