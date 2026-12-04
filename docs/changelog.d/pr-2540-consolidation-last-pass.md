## Ledger: the consolidation dispatcher read stays flat as history grows (issue #2540)

Each firing of `agent_consolidate_all` read the last pass of each due agent
with `execution::latest_with_search_attrs`. The GIN index on `search_attrs`
named every pass of the agent that retention keeps, so each read fetched all
of them from the heap and sorted them to return one row.

- **New read `execution::latest_consolidation_pass`.** It equals
  `latest_with_search_attrs` with `{"agent_consolidation_of": agent}`, and
  walks an index in the order of the result, so it stops at the first row.
  `postgres::Directory::last_pass` in the agent crate calls it.
  `execution::CONSOLIDATION_PASS_ATTR` names the key. A test checks that the
  agent's `CONSOLIDATION_ATTR` equals it.
- **Migration `20261204171938_harvest_we_consolidation_pass_index`.** A
  partial index, `idx_harvest_we_consolidation_pass`, on the workflow name,
  the agent, `state = 'RUNNING'` and the start. Guarded build: an operator can
  prebuild the index `CONCURRENTLY`. No `WorkflowEvent` variant, no replay
  impact.
- **Measurement.** One firing over 1,000 agents takes 27,619 → 15,008,
  57,065 → 15,310 and 143,522 → 14,813 buffers at 7, 30 and 90 days of
  history. The read takes 18.8 → 3.0, 56.7 → 4.0 and 163.7 → 4.0 buffers per
  call. Each pass run writes about 330 more WAL bytes. Other runs write no
  entry. `docs/performance-consolidation-last-pass.md` has the full record.
- **Harness.** `consolidation_last_pass_perf` in the agent crate drives one
  firing through `postgres::consolidate_all` on a worker. Three checks always
  run: the attribute names match, the reads agree on an edge fixture and a
  production fixture, and the read stays on the index with a flat buffer
  count at three history lengths. The `#[ignore]`d capture writes
  `docs/perf-artifacts/consolidation-last-pass/`.
