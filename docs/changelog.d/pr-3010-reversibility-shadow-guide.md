## Agent: document the `Shadow` mode of write reversibility (issue #3010)

Part of epic #2972, phase 1 ("Shadow"). This change closes phase 1. An
operator needs one guide to opt in to `Shadow` safely, and the drain
precondition is easy to miss.

- **The guide.** Section 29 of
  [`docs/agent-adapter.md`](../agent-adapter.md#29-reversibility-of-agent-writes-issue-2972)
  gains a `Shadow` part. It covers the opt-in and the ceiling, the patch
  ids, the drain precondition and its order of steps, and why the harness
  allows `Shadow` only. It also covers the table layer, `attended` and the
  waivers, units and the pivot rule, the follow-up seed, violations and
  demotions, durable peers and the receiver rule, the fan-out, the
  speculative rule, and the counters and their metrics. A compiled example
  sets the ceiling, a waiver and a task opt-in. The guide links the hub
  and the [phase 1 record](../design/DESIGN-2972-1-shadow.md#10-gate-and-what-it-ships)
  for each table, so it copies none.
- **The record.** Section 9 row 5 of the phase 1 record (a memory write
  commits the unit, and a later suffix undo gets `unit_committed`) is now
  marked phase `1, 3`. The phase 3 record cites it.
- **A counter that no slice filled.** `RevCounters.unclassified_outcomes`
  now counts each outcome of a call that ran with no class: an old worker
  that dropped `rev`, a mandate refusal or an unknown tool. Section 5.3 of
  the phase 1 record asked for it. The landing and the unit phase do not
  change.

No new `WorkflowEvent` variant, no new writer of `harvest_events`, no
migration and no SQL. A run with no opt-in records the same bytes as
before.

Tests: `reversibility_docs` gains a guard that reads the patch table of the
hub. The guide section must name each patch id of phase 1 and link the gate
of the phase 1 record and the hub drain precondition. A second case pins
the table scan. A workflow unit test checks the `unclassified_outcomes`
count. The guide doctests compile the new example.
