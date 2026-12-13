# Design — Issue #2862: tape rough edges

Issue #2862 is a Snag report on the shed, breaker and debounce tapes and on
retry ride-through. It files no bug. Its digest lists five rough edges in
the tapes. This record closes all five.

**No migration. No new `WorkflowEvent` variant. No query. No route change.**
The tapes live in the CLI crate. They are pure and in-memory.

---

## 0. Planning record

### 0.1 Facts found before the plan

- The shed tape and the breaker tape compute `base + offset` on an
  `Instant`. That addition panics on overflow.
- The engine shedder and breaker use only `saturating_duration_since`.
  So a saturated instant is safe to pass in.
- The debounce tape saturates a far offset to `Timestamp::MAX`. That is
  late in year 9999. Its runs keep the raw offsets. So a far run reports
  `fires_at < first_seen`.
- The shed tape sorts samples with a stable sort. So samples at the same
  offset keep their order on the tape. Its docs say "any order".
- The production debounce upsert joins any trigger that arrives before the
  poller claims the row. The claim comes after the deadline. The tape fires
  each row at its deadline.
- Admission rejects a debounce key longer than `DEBOUNCE_KEY_MAX_BYTES`. The
  tape debounces it.
- The cost and limit tapes use no `Instant`. They saturate each sum.

### 0.2 Brainstorm — how can each edge close?

| # | Idea | Verdict |
|---|------|---------|
| B1 | Clamp each shed and breaker offset before the `Instant` add. | **Adopted.** One shared horizon, `Timestamp::MAX`, the same as the debounce tape. |
| B2 | Use `checked_add` and skip a far event. | Rejected. A dropped event changes the counts. |
| B3 | Sort shed samples by `(at, age)`. The result then ignores input order. | Rejected. It invents an order that no sampler gives. The gate obeys the last sample. |
| B4 | State the tie rule of the shed tape. Pin it with a test. | **Adopted.** It matches the debounce tape. |
| B5 | Only document that poll lag changes the run count. | Rejected. An operator cannot then bound the effect. |
| B6 | Add a claim lag. The poller claims a row that long after its deadline. A trigger before the claim joins the row. | **Adopted.** A lag of zero keeps the old result. |
| B7 | Model poll ticks at multiples of an interval. | Rejected. A real poller has no fixed phase. A fixed lag is simpler and gives the worst delay. |
| B8 | Count a trigger with an over-long key as rejected. It starts no run. | **Adopted.** It matches admission. |
| B9 | Clamp the debounce offsets to the horizon too. Compute `capped` on the engine timestamps. | **Adopted.** Then `last_seen <= fires_at` always holds, and a far run is not `capped`. |
| B10 | Add Verus proofs for the tapes. | Rejected. The tapes are offline analysis, not engine invariants. Property tests encode the oracles of the report. |

### 0.3 Reverse brainstorm — how can this change do harm?

| # | How to make it harmful | Mitigation |
|---|------------------------|------------|
| R1 | Clamp the instant but not the reported offset. The shedder then sees a fresh sample, and the tracker sees a stale one. | Clamp the offset once, at input. The tracker and the engine read the same value. |
| R2 | A horizon instant overflows on some platform. | The clock halves the horizon until it fits. The shed and breaker tapes clamp to that horizon, so the tape and the engine agree on each platform. No add panics. |
| R7 | Far events land in input order after the clamp. | Each tape sorts by the raw offset first, then clamps. |
| R8 | A clamped outage end heals a far outage. | Only the outage start saturates. An outage that ends past the horizon covers the far calls. |
| R3 | A claim lag changes the result for a lag of zero. | `replay` and `sweep` call the lagged forms with zero. The old unit tests stay unchanged. |
| R4 | A rejected trigger counts as collapsed. | `collapsed` subtracts the rejected count. A property checks the sum. |
| R5 | `capped` changes for a normal run. | Both forms agree below the horizon. A property checks `capped` against the trailing edge. |
| R6 | A new public field breaks a caller. | No caller outside the tape tests builds a report. |

### 0.4 Six thinking hats

| Hat | Notes |
|-----|-------|
| White | Five edges. One panic in two tapes, one doc gap, one model gap, one admission gap, one far run before its trigger. No production caller. |
| Red | A tool that panics on input, or reports a run before its trigger, loses trust. |
| Black | More public surface: two functions and two fields. A claim lag is a model, not a measure. |
| Yellow | Sibling tapes agree on the horizon and the tie rule. The lag bounds the poll effect. |
| Green | A shared `tape_clock` module holds the horizon. Later tapes reuse it. |
| Blue | Red: one failing test for each edge, and property tests for the oracles. Green: the smallest fix for each. Refactor: shared clock, docs, changelog. Then a multi-angle review. |

---

## 1. Change

- New `tape_clock` module: `TAPE_HORIZON` and a `TapeClock` that holds the horizon of the platform clock.
- Shed tape: sort by raw offset, then clamp. State the tie rule.
- Breaker tape: clamp each call offset and each outage start.
- Debounce tape: clamp each offset. Add `replay_with_lag` and
  `sweep_with_lag`. Add `TapeReport::claim_lag` and `TapeReport::rejected`.
  Compute `capped` from the engine deadline.

## 2. Tests

| Edge | Test |
|------|------|
| 1 | `far_offsets_saturate_at_the_horizon` in the shed and breaker tapes, `far_samples_keep_their_raw_order`, `a_far_outage_covers_far_calls`. |
| 2 | `samples_at_one_offset_keep_their_tape_order` |
| 3 | `a_claim_lag_joins_a_late_trigger`, `a_zero_lag_matches_replay` |
| 4 | `an_over_long_key_is_rejected` |
| 5 | `a_far_trigger_fires_at_its_offset` |
| All | `tests/integration/tape_properties.rs` encodes the oracles of the report. |
