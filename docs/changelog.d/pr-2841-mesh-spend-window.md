## Ledger: the mesh budget read stays flat as history grows (issue #2841)

A `MeshBudget` read the spend of its mesh before each model turn with
`llm_ledger::spend_for_search_attrs`. The GIN index on `search_attrs` named
every run of the mesh that retention keeps, so the read fetched each of them
from the heap. Its cost grew with the history.

- **New read `llm_ledger::spend_for_mesh`.** It reads only the runs that are
  active, or that ended in the window. A ledger row is never newer than the
  end of its run, so no other run can hold a row in the window. The result
  equals `spend_for_search_attrs` with `{"agent_mesh": mesh}`. The end bound
  starts one hour before the window, because the worker clock stamps
  `completed_at` and the database clock stamps `recorded_at`.
  `postgres::LedgerSpend` in the agent crate calls it.
  `llm_ledger::MESH_SEARCH_ATTR` names the key, and the agent's `MESH_ATTR`
  now comes from it.
- **Migration `20261202193954_harvest_we_agent_mesh_index`.** A partial
  index, `idx_harvest_we_agent_mesh`, on the mesh and the run end, and a
  statistics object, `harvest_we_agent_mesh_stats`, on the same expressions.
  Guarded build: an operator can prebuild the index `CONCURRENTLY`. The
  statistics need Postgres 14. Run `ANALYZE harvest_workflow_executions` after
  the migration. No `WorkflowEvent` variant, no replay impact.
- **Measurement.** The daily read takes 3,775 → 1,093, 15,849 → 1,102 and
  45,122 → 1,111 buffers per call at 7, 30 and 90 days of history. A monthly
  window that covers the whole history costs what it did. Each agent run
  writes about 115 to 145 more WAL bytes.
  `docs/performance-mesh-spend-window.md` has the full record.
- **Harness.** `cargo xtask perf mesh-spend-window` runs
  `mesh_spend_window_perf::zz_capture_mesh_spend_window_evidence`. Two checks
  always run: the reads agree on an edge fixture, and the plan stays on the
  index with a flat buffer count at three history lengths.
