## Fix — a trailing worker clock no longer drops tenant LLM spend (PR #2858)

The tenant LLM budget read found runs by their end time. `completed_at` comes
from the worker clock, and the ledger `recorded_at` comes from the database
clock. A worker clock that trailed the database could stamp an end before the
window start on a run whose last row was inside the window. The tenant sum then
dropped that spend, so a tenant could pass its cap. The run bound now starts
one hour before the window (`llm_budget::TENANT_SPEND_CLOCK_MARGIN_SQL`), as
PR #2853 does for the mesh read. `recorded_at` still decides each row.

No migration, no `WorkflowEvent` variant, no replay impact. The edge fixture of
`llm_spend_covering_index_does_not_change_the_spend` gains a skewed run, which
failed before the fix. A harness re-run shows `idx_harvest_we_llm_tenant` still
serves the read, at under 1% more buffers.
