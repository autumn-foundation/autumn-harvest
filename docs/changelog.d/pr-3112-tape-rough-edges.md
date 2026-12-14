## Tape rough edges (issue #2862)

The Snag report in issue #2862 lists five rough edges in the replay tapes.
This change closes all five. The tapes stay pure and in-memory. The change adds
no event, no migration and no query.

- The shed tape and the breaker tape no longer panic on a far offset. The
  new `autumn_harvest_cli::tape_clock` module holds `TAPE_HORIZON`, the last
  instant that the engine timestamps hold. Each tape clamps its offsets to
  it before the replay, so all three tapes saturate at the same point. A
  platform clock that cannot hold the horizon gets a shorter one. Far events
  keep the order of their raw offsets. An outage end does not saturate, so an
  outage that ends past the horizon covers the far calls.
- The shed tape states its tie rule. Samples at the same offset keep their
  tape order, so the last one decides the gate.
- The debounce tape models poll lag. `replay_with_lag` and `sweep_with_lag`
  take a claim lag. A trigger that arrives after the deadline but before the
  claim joins the row, as the production upsert does. A lag of zero gives
  the old result. `TapeReport::claim_lag` records the lag.
- The debounce tape rejects a key longer than `DEBOUNCE_KEY_MAX_BYTES`, as
  admission does. `TapeReport::rejected` and `SweepRow::rejected` count
  those triggers. They start no run, and `collapsed` does not count them.
- A far debounce run no longer reports a start before its trigger.
  `capped` now compares the engine deadline with the engine trailing edge.
  So a run at the horizon is not capped.

Unit tests in each tape cover each edge. The new property suite
`tests/integration/tape_properties.rs` encodes the oracles of the report:
the shed episode invariants, the breaker conservation and order laws, and
the debounce run accounting. Each generator mixes in offsets up to
`Duration::MAX`. The design record is `docs/design/DESIGN-2862.md`.
