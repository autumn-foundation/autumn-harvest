## Agent: open a unit per durable op and carry the follow-up seed (issue #3004)

Part of epic #2972, phase 1 ("Shadow"). A durable agent must not get a
fresh pivot budget by booking a follow-up. A follow-up op now continues
the unit of the op that booked it. Under `Shadow` no decision changes,
and the counters show each would-be pivot Ask of the follow-up. An agent
with no opt-in records the same bytes as before.

- **A unit per op.** A message, a peer message and a heartbeat tick each
  open a fresh unit. A steer joins the running op, so it opens none. An
  interrupt ends the op and its unit. An interrupted op books no
  follow-up, so nothing continues its unit.
- **The seed.** A booking writes `AgentState.followup_unit` with the
  sequence number of the unit and its frozen phase. An op end freezes the
  registry, so a shared step makes the seed at least `Committed`. A
  `Breached` unit stays `Breached`. A later booking replaces the seed, and
  an op that is `Off` writes none.
- **The follow-up.** A `FollowupDue` op takes the seed and continues its
  unit. It counts no new unit. A missing seed starts `Committed`, so a
  follow-up after an old worker or an `Off` booking asks for its first C
  or P step. A seed phase that the op cannot read starts `Breached`.
- **Verus.** The kernel functions `frozen` and `resumed` have Verus
  copies. The theorem `theorem_a_followup_after_a_pivot_starts_committed`
  proves V8 of section 7 of the phase 1 record.

No new `WorkflowEvent` variant, no new writer of `harvest_events`, no
migration and no SQL. The seed is a field of the durable state, which
continue-as-new already carries.

Tests: `durable_agent` runs record row 14 and criterion 8.2: a follow-up
after a pivot starts `Committed`, with and without continue-as-new, and a
follow-up with no seed starts `Committed`. `agent_reversibility` runs the
`Shadow` analog of record row 11 with two heartbeat ticks, an interrupt
that ends its unit and a steer that joins one. Kernel, unit-state and
agent unit tests cover the freeze, the resume and each op source.
