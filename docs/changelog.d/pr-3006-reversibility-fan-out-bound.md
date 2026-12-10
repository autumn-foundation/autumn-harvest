## Agent: bound the fan-out under Enforce and count siblings under Shadow (issue #3006)

Part of epic #2972, phase 1 ("Shadow"). Fan-out siblings run in their own
histories, so N children could each send an email outside the pivot rule
of their parent (R17). A run that opts in now bounds or counts them. A
run with no opt-in plans and records each round as before.

- **The bound.** The kernel function `fan_out_bound` gives the fan-out
  bound of a round. Under `Enforce` it is at most 1, so each delegation
  runs inline on the shared run tree, with no `SerialReason`. The pivot
  rule then sees each child call. `Off` and `Shadow` keep the
  `parallel_children` bound of the task. The bound reads the recorded
  mode, so it is gated on the `agent_reversibility` patch.
- **The count.** Under `Shadow` the siblings still run at the same time.
  The parent counts each sibling that starts as one opaque P step of its
  unit, in input order. The step counts `opaque_steps`, and a would-be
  pivot Ask counts `pivot_asks` and opens the next unit. A read-only
  sibling counts as P too, as issue #2994 decided, so the ticket's
  read-only exception does not apply.
- `Enforce` stays refused by the harness until #3031. Its path is
  covered by a kernel test and a plan property test. #3030 owns the
  `Enforce` half of record row 12.

No new `WorkflowEvent` variant, no new writer of `harvest_events`, no
migration and no SQL.

Tests: `fan_out` runs the `Shadow` analog of record row 12. Two
delegations still start two child runs, count two opaque P steps and one
would-be pivot Ask, and replay strictly. A run with no opt-in counts
nothing. The `agent_reversibility` report test now counts the opaque steps
of its fan-out.
