# The mesh spend read fetched every run the mesh ever had

🎯 **Workload.** An agent mesh with a `MeshBudget` checks its spend before
each model turn. `AgentHarness::check_mesh_budget` calls
`postgres::LedgerSpend::read` (`crates/autumn-harvest-agent/src/postgres.rs`),
which reads each shard once. Before this change it called
`llm_ledger::spend_for_search_attrs` with `{"agent_mesh": "<mesh>"}`:

```sql
SELECT ... SUM(l.input_tokens + l.output_tokens), SUM(l.cost_usd_micros)
  FROM harvest_llm_ledger l
  JOIN harvest_workflow_executions e ON e.id = l.workflow_exec_id
 WHERE e.search_attrs @> $1 AND l.recorded_at >= $2
   AND e.state NOT IN ('MIGRATED', 'MIGRATING')
```

The GIN index on `search_attrs` names every run of the mesh that retention
keeps. Mesh runs interleave in time with all other runs, so the bitmap heap
scan touched almost every heap page of the retained era. The cost grew with
the history, while the answer stayed the same size (issue #2841).

## 💡 Mechanism

A ledger row is never newer than the end of its run. Each row commits in the
transaction that appends its completion event, and a terminal run takes no
more completions. So only a run that is active, or that ended in the window,
can hold a row in the window. The tenant read (`llm_budget::LLM_SPEND_SQL`,
issue #1997) already uses that invariant.

The change has three parts:

- **`llm_ledger::spend_for_mesh`** reads one mesh:

  ```sql
  WHERE (e.search_attrs -> 'agent_mesh') = $1
    AND COALESCE(e.completed_at, 'infinity'::timestamptz) >= $2 - interval '1 hour'
    AND l.recorded_at >= $2
    AND e.state NOT IN ('MIGRATED', 'MIGRATING')
  ```

  `$1` is the mesh as a JSON string. For a scalar value, `@>` and the
  equality of `->` match the same runs. An array or an object under the key
  matches neither. `LedgerSpend` now calls it. `spend_for_search_attrs` stays
  for other attributes.

  The one-hour margin covers two clocks. `recorded_at` is the database
  `NOW()`, but the engine stamps `completed_at` with the clock of the worker
  host. A worker clock that trails the database could stamp an end just
  before midnight on a run whose last row lands just after it. The margin
  adds only the runs that ended in that hour, and `l.recorded_at` still
  decides each row. The edge fixture holds such a run.
- **`idx_harvest_we_agent_mesh`**, a partial btree index on
  `((search_attrs -> 'agent_mesh'), COALESCE(completed_at, 'infinity'))
  WHERE (search_attrs -> 'agent_mesh') IS NOT NULL`. A run outside every mesh
  is not in it. The `IS NOT NULL` predicate follows from the equality, so the
  read needs no extra clause to use the index.
- **`harvest_we_agent_mesh_stats`**, extended statistics on the same two
  expressions. The planner reads no statistics from a partial index. Without
  them it guessed 0.5% of the table for the mesh and a third for the end time.
  On a short history it then probed the ledger once per run: 10,349 buffers
  at 7 days, against 950 for a hash join. With them the estimate lands within
  a few percent (5,746 estimated, 5,763 actual) and the plan is a hash join at
  every size measured. Statistics on expressions need Postgres 14. The
  migration skips them on an older server. The read is then still bounded, but
  it can plan the probe.

## 🔬 Harness

`crates/autumn-harvest/tests/integration/mesh_spend_window_perf.rs`. The
fixture is the one in the issue, anchored at 2026-06-01 18:00 UTC:

- Mesh `support` starts 7,200 runs a day. `billing`, `research`, `ops` and
  `triage` start 1,000 each. Background runs with other attributes start
  7,200.
- 90% of the runs last 1 to 30 minutes, 7% 1 to 12 hours, 3% 1 to 10 days.
- Each agent run has 1 to 5 ledger rows, spread over its life.
- 7, 30 and 90 days of history, each in a fresh database, `VACUUM ANALYZE`d.

The reads go through `spend_for_mesh` and `spend_for_search_attrs`, five calls
each, with `pg_stat_statements` reset before each group. "Before" drops the
index and the statistics and runs the old read. Postgres 16, 1 GB
`shared_buffers`, warm cache. `cargo xtask perf mesh-spend-window` reproduces
it. The artifacts are in `docs/perf-artifacts/mesh-spend-window/`.

## 📊 Results

Buffers per call (`shared_blks_hit + shared_blks_read`):

| History | Window | Before | After | Δ |
|---|---|--:|--:|--:|
| 7 d | `support`, daily | 3,775 | 1,093 | −71% |
| 30 d | `support`, daily | 15,849 | 1,102 | −93% |
| 90 d | `support`, daily | 45,122 | 1,111 | −98% |
| 7 d | `billing`, daily | 3,768 | 863 | −77% |
| 30 d | `billing`, daily | 14,888 | 883 | −94% |
| 90 d | `billing`, daily | 44,122 | 1,260 | −97% |
| 7 d | `support`, last hour | 3,374 | 305 | −91% |
| 30 d | `support`, last hour | 8,828 | 308 | −97% |
| 90 d | `support`, last hour | 9,105 | 828 | −91% |
| 7 d | `support`, monthly | 6,764 | 6,789 | 0% |
| 30 d | `support`, monthly | 28,925 | 28,870 | 0% |
| 90 d | `support`, monthly | 63,897 | 37,585 | −41% |

The daily read is flat at about 1,100 buffers from 7 to 90 days. It reads the
~5,770 runs that can hold a row, not the 50,400 to 648,000 runs of the mesh.

A monthly window that covers the whole retained history cannot shrink: every
run of the mesh can hold a row. There the read costs what it did before.

Mean execution time per call, warm cache. Treat these as a direction, not a
benchmark. The ranges span three captures, one of them before the clock
margin.

| History | `support` daily before | after |
|---|--:|--:|
| 7 d | 26.3 – 56.8 ms | 6.0 – 6.8 ms |
| 30 d | 80.9 – 95.9 ms | 6.2 – 6.5 ms |
| 90 d | 191.6 – 240.0 ms | 6.2 – 7.8 ms |

A monthly window over the whole history takes about the same time either way
(30 days: 180.6 ms before, 189.7 ms after).

**Write cost.** 10,000 agent runs inserted and completed, WAL from
`pg_stat_statements`:

| History | Without index | With index | Per agent run |
|---|--:|--:|--:|
| 7 d | 24,157,559 B | 25,602,073 B | +144 B |
| 30 d | 24,248,710 B | 25,471,577 B | +122 B |
| 90 d | 24,244,726 B | 25,406,534 B | +116 B |

A run with no mesh writes no entry. `completed_at` and `search_attrs` are in
other indexes already, so no update loses HOT. The index is 5.3 MB, 23 MB and
69 MB at 7, 30 and 90 days.

**Equivalence.** `mesh_spend_matches_the_search_attrs_read` checks both reads
for three meshes and three windows on an edge fixture: a run that ended
exactly at the window start, one microsecond before it, unpriced calls,
`MIGRATED` and `MIGRATING` runs, an array and an object under the key, a run
with no attributes, a child run with more attributes, and a run whose worker
clock stamped its end before the window while its last row is inside it. The capture checks
the four reads of each size too.

**Plan guard.** `mesh_spend_stays_flat_as_history_grows` seeds a tenth of the
fixture at 7, 30 and 90 days. It asserts that the read uses the mesh index,
never the GIN index, that the estimate is within 2x on Postgres 14 or later,
and that the buffers at 90 days are at most twice those at 7 days. On that
fixture the read takes 104, 113 and 115 buffers, and the old read 385, 1,481
and 4,331.

## Negative results kept

- The time predicate alone, without the index, does not move the buffers. The
  issue measured it: 3,775 against 3,775 at 7 days.
- The index without the statistics plans a nested loop at 7 days. That costs
  10,349 buffers, nearly three times the old read, although it ran in about
  half the time on a warm cache.
- A partial predicate of `search_attrs ? 'agent_mesh'`, as in the issue's
  diagnostic, makes it worse. The planner estimates `?` with a fixed small
  selectivity. The read then needs that clause too, and the estimate falls.
- `INCLUDE (state, id)` does not buy an index-only scan. The planner cannot
  serve `search_attrs -> 'agent_mesh'` from the index alone, so the scan is a
  bitmap heap scan of the runs in range either way. The index leaves it out.
