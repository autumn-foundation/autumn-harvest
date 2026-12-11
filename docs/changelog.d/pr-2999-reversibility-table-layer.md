## Agent: classify each call in the model turn and add the reversibility table layer (issue #2999)

Part of epic #2972, phase 1 ("Shadow"). An opted-in model turn now
records the class of each call, and the reversibility table of hub
section 1.4 is its own `Strictest` layer. Under `Shadow` no decision
changes, and the workflow counts each would-be Ask or Deny. A run with no
opt-in sends no reversibility input, records no class and keeps its bytes.

- **The request.** The workflow sets `ModelTurnRequest.rev` only when the
  effective mode is not `Off`. It carries the mode, the vocab, `attended`
  and whether the run is a draw or a probe. Issue #3001 fills its waivers.
- **The class.** The model-turn activity records one `CallClass` for each
  call in `ModelTurn.classes`, a denied call included. The bound is the
  declared class after the kernel clamp. When the clamp raises it,
  `declared` keeps the declaration for the counters. An unknown tool
  records `(External, Irreversible, Declared)`.
- **The vocab clamp.** The new kernel functions `inside` and `emit` clamp
  each recorded class to the vocab of the run (hub section 1.3). `emit`
  never gives `Unknown` and never lowers a class. A basis outside the vocab
  records as `Declared`. Verus proves V7 of the phase 1 record:
  `theorem_an_emitted_class_is_inside_the_vocab_and_at_least_the_true_class`,
  `theorem_emit_raises_a_class_no_further_than_it_must` and
  `theorem_emit_is_monotone`.
- **The table layer.** The activity applies the table after the app
  policy and the flow rules. Under `Enforce` the stricter answer wins, and
  on a tie the app decision keeps its reason. So an app `by_name` Allow
  cannot lower a table Ask (R21). Under `Shadow`, and under a request mode
  that this binary does not know, the app decision stays. The activity
  skips the stand-in of a tool that the workflow runs itself.
- **The workflow read.** Before each round the workflow reads the turn
  once. Each call counts in `calls` at its declared class. A call counts
  in `would_ask` or `would_deny` at its gate cell when the table is
  stricter than the app layers. A tool that the workflow runs itself takes
  the class of `WorkflowRun::class`. Under `Enforce` the workflow adds the
  table term of those calls itself.
- **Unclassified turns.** A turn with calls and no classes, from an old
  model-turn worker, counts in `unclassified_turns`. Under `Enforce` each
  of its calls that the workflow does not run itself is denied with "call
  the tool again".
- **Unknown values.** A recorded class, declared class or basis outside
  the vocab of the run fails the workflow task through the contained panic
  of hub M7. It never reads as a known value.

Phase 1 still refuses an `Enforce` ceiling, so the `Enforce` paths run in
unit tests only. #3030 owns the `Enforce` halves of record rows 1 and 8.
No new `WorkflowEvent` variant, no new writer of `harvest_events`, no
migration and no SQL. The only new bytes are the `rev` field of an
opted-in turn request and the `classes` of its recorded turn.

Tests: a unit test of the `turn` module checks all twelve cells, with a
verified and a declared basis, under each app answer, `Shadow` and
`Enforce`. It also checks the workflow-run classes, the unclassified rule,
the recorded modifiers and the M7 panic. Kernel tests check `emit` over
its input space. `tests/agent_reversibility.rs` checks the activity with
no opt-in, under `Shadow` and under `Enforce`. A `Shadow` `agent_loop` run
on SQLite records would-be Asks at the reachable cells, runs every call as
before and replays strictly. A history with an unknown recorded class fails
its replay with a contained panic. The #2998 report test now expects the
counts of its calls.
