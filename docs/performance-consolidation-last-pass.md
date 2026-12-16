# The consolidation dispatcher read every pass each agent ever had

🎯 **Workload.** One firing of the dispatcher `agent_consolidate_all`
(issue #2540) on Postgres. The activity `agent_consolidate_due` lists the
running agents of each scheduled kind. It loads the episode log of each
agent. For each agent with a pending episode, `postgres::Directory::last_pass`
reads the newest consolidation pass of the agent. Before this change that
read called `execution::latest_with_search_attrs` with
`{"agent_consolidation_of": "<agent>"}`:

```sql
SELECT state, started_at FROM harvest_workflow_executions
 WHERE workflow_name = $1 AND search_attrs @> $2
 ORDER BY (state = $3) DESC, started_at DESC
 LIMIT 1
```

The GIN index on `search_attrs` names every pass of the agent that retention
keeps. So the bitmap heap scan fetched each of those passes, and a sort kept
one row. A firing sends one such read for each due agent. The firing cost
grew with the retained history, while its answer stayed the same size.

**Outcome: index-ordered read. Firing buffers −45.7%, −73.2% and −89.7% at
7, 30 and 90 days of history. The read is 3 to 4 buffers per call at every
length.**

## 🎯 Fixture

[`crates/autumn-harvest-agent/tests/consolidation_last_pass_perf.rs`](../crates/autumn-harvest-agent/tests/consolidation_last_pass_perf.rs)
seeds the history in SQL, then drives one firing through the public entry
point `postgres::consolidate_all`. A real worker runs it, with
`postgres::Directory`, `PostgresEpisodeStore` and `PostgresMemoryStore`.

- 1,000 running agents over four scheduled kinds. One in five has no pending
  episode, so it is idle. The newest pass of one agent in fifty still runs.
- The history fired every five minutes and started four passes each time,
  round robin. That is 8,064, 34,560 and 103,680 passes at 7, 30 and 90
  days: 9, 35 and 104 for each agent.
- 20,000 background runs a day with other attributes, and 1,000 ended agent
  runs that carry `agent_kind`.
- Every run goes in in start order, as the engine writes them. So the passes
  of one agent share heap pages with every other run of their era.
- The firing starts at most four passes. So the read covers 800 agents: 780
  due and 20 whose pass still runs.

| history | runs | heap pages | passes | passes of one agent |
|---|--:|--:|--:|--:|
| 7 days | 150,064 | 3,567 | 8,064 | 9 |
| 30 days | 636,560 | 15,452 | 34,560 | 35 |
| 90 days | 1,905,680 | 46,476 | 103,680 | 104 |

The worker connects as its own role, `ledger_worker`. So the
`pg_stat_statements` rows of the firing do not mix with the statements of the
harness.

## 📈 Profile (before)

`pg_stat_statements`, worker role only, one firing:

| history | firing buffers | last-pass read buffers | share | calls | share of calls | buffers per call |
|---|--:|--:|--:|--:|--:|--:|
| 7 days | 27,619 | 15,008 | 54.3% | 800 | 10.3% | 18.8 |
| 30 days | 57,065 | 45,396 | 79.6% | 800 | 12.7% | 56.7 |
| 90 days | 143,522 | 130,940 | 91.2% | 800 | 10.1% | 163.7 |

The read is the top statement by buffers at each length. The second is the
episode-log load (`harvest_agent_store_docs`, 2,860 buffers at each length).
That read is a primary-key read, and its cost does not grow with history. By
calls the read is third, after `SELECT 1` pings and the episode-log load.

At 90 days 81,087 of the 130,940 blocks came from disk, with 128 MB of shared
buffers. The wait samples of the worker role show `IO:DataFileRead` 17 times
before the change and none after. No statement wrote temp blocks.

## 🧭 Plan

Before, 90 days, agent `support/a-4`
([`before-plans.txt`](perf-artifacts/consolidation-last-pass/before-plans.txt)):

```text
Limit (actual rows=1)  Buffers: shared hit=153 read=3
  ->  Sort  Sort Method: top-N heapsort
        ->  Bitmap Heap Scan on harvest_workflow_executions (actual rows=104)
              Recheck Cond: (search_attrs @> '{"agent_consolidation_of": "support/a-4"}')
              Filter: (workflow_name = 'agent_consolidate')
              Heap Blocks: exact=104
              ->  Bitmap Index Scan on idx_harvest_we_search (actual rows=104)
                    Buffers: shared hit=52
```

After ([`after-plans.txt`](perf-artifacts/consolidation-last-pass/after-plans.txt)):

```text
Limit (actual rows=1)  Buffers: shared hit=4
  ->  Index Scan Backward using idx_harvest_we_consolidation_pass (actual rows=1)
        Index Cond: ((workflow_name = 'agent_consolidate')
                     AND ((search_attrs -> 'agent_consolidation_of') = '"support/a-4"'))
```

The Sort node and the bitmap heap scan are gone. The scan reads one index
leaf path and one heap row. The planner estimates 511 rows for the agent and
finds 104. A partial index has no statistics for its expressions. With
`LIMIT 1` and the order in the index, the estimate does not change the plan.

## 💡 Mechanism

Rows read per call grow with the passes of the agent: 9, 35 and 104. Each
row is on its own heap page, because the passes interleave in time with all
other runs. The query needs only the first row of an order that an index can
hold: the agent, then a running pass first, then the newest start.

## 🔧 Change

- **`execution::latest_consolidation_pass`** and
  **`LATEST_CONSOLIDATION_PASS_SQL`**:

  ```sql
  SELECT state, started_at FROM harvest_workflow_executions
   WHERE workflow_name = $1
     AND (search_attrs -> 'agent_consolidation_of') = $2
   ORDER BY (state = 'RUNNING') DESC, started_at DESC
   LIMIT 1
  ```

  `$2` is the agent id as a JSON string. `'RUNNING'` is a literal. A bound
  state value would not match the index expression, and the plan would sort
  again. `postgres::Directory::last_pass` now calls it.
  `latest_with_search_attrs` stays for other attributes.
- **Migration `20261204171938_harvest_we_consolidation_pass_index`.** A
  partial btree index, `idx_harvest_we_consolidation_pass`, on
  `(workflow_name, (search_attrs -> 'agent_consolidation_of'), (state = 'RUNNING'), started_at)
  WHERE (search_attrs -> 'agent_consolidation_of') IS NOT NULL`.
  The equality implies the predicate, so the read needs no extra clause.

The index and the read are one access path. The index cannot serve `@>`, and
the equality read without the index has no better plan than the GIN scan.
`mesh-spend-window` (#2841) made the same pair.

**Lock.** The plain build takes `SHARE` on `harvest_workflow_executions`, so
run starts and state changes wait for it. On the 90-day fixture, 1.91M runs,
the build took 0.66 s. `lock_timeout` is 5 s. On a large table an operator
builds the index first with `CREATE INDEX CONCURRENTLY` (see the migration
header). The migration then accepts the prebuilt index if its definition
matches and it is valid, and raises an error otherwise. Both paths were
checked on the 90-day fixture. `down.sql` drops the index with an
`ACCESS EXCLUSIVE` lock held for under 1 ms. Up, down and up again applied
cleanly. `CONCURRENTLY` can leave an invalid index after a failure. The
migration then raises an error that names it, and the operator drops it with
`DROP INDEX CONCURRENTLY` before a retry.

## 📊 Measurement

`pg_stat_statements` (worker role, one firing) and `EXPLAIN (ANALYZE,
BUFFERS)`, same harness, same seed, same session. The before arm is commit
`4b82810`, the after arm is this change.

| history | firing buffers before | after | Δ | read buffers before | after | Δ | read buffers/call | rows read/call (plan) |
|---|--:|--:|--:|--:|--:|--:|--:|--:|
| 7 days | 27,619 | 15,008 | −45.7% | 15,008 | 2,400 | −84.0% | 18.8 → 3.0 | 9 → 1 |
| 30 days | 57,065 | 15,310 | −73.2% | 45,396 | 3,200 | −93.0% | 56.7 → 4.0 | 35 → 1 |
| 90 days | 143,522 | 14,813 | −89.7% | 130,940 | 3,200 | −97.6% | 163.7 → 4.0 | 104 → 1 |

Statements per firing do not change: the read is still 800 calls. Temp
blocks are 0 in both arms. Firing WAL stays between 173 kB and 185 kB in both
arms, because the read writes nothing. `pg_stat_user_indexes.idx_scan` of the
new index rose by 800 in each after window, one per read.

After the change the firing costs about the same at every history length.
The last-pass read falls from 91.2% to 21.6% of firing buffers at 90 days. It
is still the top statement by buffers, at 4 buffers per call. The rest of
the firing is the episode-log load and the bookkeeping of the four passes.

## ✅ Equivalence

- `the_consolidation_read_matches_the_search_attrs_read` runs in CI. It
  compares the two reads on an edge fixture and on a 200-agent production
  fixture, more than five calls, so the prepared read reaches its generic
  plan. The edge cases: three ended passes, an older running pass before a
  newer ended pass, two running passes, two ended passes with one start, a
  pass with more attributes, another workflow with the key, an array, an
  object and a JSON `null` under the key, no attributes, a `NULL` attribute
  column, a name with a quote and a backslash, a `MIGRATED` pass, and an
  unknown agent.
- The capture compares both reads for all 1,000 agents at each history
  length, with the index in place.
- On a tie of two ended passes with the same start, either read may return
  either state. `last_pass` reads only whether the pass runs and when it
  started, and that pair is equal. The check compares that pair. Every listed
  case also has a pinned expected value, state included.
- For a scalar under the key, `@>` and the equality of `->` match the same
  runs. An array or an object matches neither. The edge cases prove both.
- The read is a single `SELECT` in no transaction of its own. Visibility does
  not change.

## 💸 Write cost

Each probe starts 2,000 runs and completes them. `pg_stat_statements`
`wal_bytes` of the insert and the update:

| history | pass run, without index | with index | Δ | other run, without | with |
|---|--:|--:|--:|--:|--:|
| 7 days | 2,563 | 2,906 | +343 | 2,400 | 2,353 |
| 30 days | 2,555 | 2,878 | +323 | 2,371 | 2,369 |
| 90 days | 2,529 | 2,853 | +324 | 2,342 | 2,329 |

A pass run writes one entry when it starts and one when its state leaves
`RUNNING`, because `state = 'RUNNING'` is in the key. A run with no pass
attribute writes no entry. Its difference is within the spread of the probe.
`search_attrs` and `state` are in other indexes already, so no update loses
HOT. At the fixture rate, four passes every five minutes, that is about
390 kB of WAL a day. The index is 0.9 MB, 3.7 MB and 8.7 MB at 8,064, 34,560
and 103,680 passes: about 85 bytes for each pass.

## Not measured

- The fixture holds one shard. `Directory::last_pass` reads each shard of its
  group once, so the saving repeats for each shard.
- The wait samples show `Lock:transactionid` and `Lock:tuple` waits in some
  windows of both arms, and none in others. They do not follow the change or
  the history length. They are not attributed here.

## 🔬 Reproduce

Point `HARVEST_TEST_DATABASE_URL` at an admin URL of a server that preloads
`pg_stat_statements`. Without it the tests start a Postgres 16 container.

```sh
# The checks that run in CI.
cargo test -p autumn-harvest-agent --features postgres \
  --test consolidation_last_pass_perf

# The capture: seeds 7, 30 and 90 days and drives one firing at each.
LEDGER_ARM=after cargo test -p autumn-harvest-agent --features postgres \
  --test consolidation_last_pass_perf zz_capture -- --ignored
```

`LEDGER_ARM=before` on commit `4b82810` writes the baseline. Each arm writes
`docs/perf-artifacts/consolidation-last-pass/<arm>-capture.md` and
`<arm>-plans.txt`.
