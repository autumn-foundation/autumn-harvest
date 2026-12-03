# Redundant prefix indexes outside the hot tables (issue #2795)

The [#2684 audit](performance-redundant-index-drop.md) read the indexes of
the three hot tables only. A second audit read the catalog of all 75 tables,
built from every `up.sql` on Postgres 16.15. It found four non-unique
indexes whose key is the exact leading prefix of another index on the same
table. Neither index of a pair has a predicate. Migration
`20261202192955_harvest_drop_redundant_prefix_indexes` drops all four.

> **This is a reference measurement, not an SLO.** It comes from one local
> Postgres 16 with 128 MB of shared buffers, `full_page_writes = on` and
> `wal_compression = off`.

## TL;DR

* **A payload ref insert writes 40.5% less WAL.** The key index of
  `harvest_payload_refs` was 142 MB next to a 177 MB primary key. A random
  content hash lands on a new leaf of that tree on almost every insert.
* **A completion delivery insert writes 23.2% less WAL, and an outcome
  update 22.8% less.** The outcome update changes `next_attempt_at`, which
  `idx_harvest_completion_deliveries_due` holds. So it is never HOT, and it
  wrote an entry into the redundant index on each attempt.
* **No reader gets more expensive.** Each reader moves to the covering
  index, with the same buffer count and the same scan type.
* **The two other drops are not measured.** The throttle and calendar
  indexes are redundant by the same rule. The plans already never chose the
  throttle index.
* **The `e2e_bench` throughput profile does not reach these paths.** That
  bench offloads no payload and registers no callback. So the saving is on
  the payload offload and completion callback paths only. This page does
  not claim a throughput change.

## The rule

A b-tree on `(a)` serves no query that a b-tree on `(a, b)` cannot serve,
when both have no predicate and the same operator class, collation and sort
order on `a`. The leading-prefix range of `(a, b)` holds the same tuples.
So the shorter index adds only write cost.

| Dropped index | Covered by | Write path |
|---|---|---|
| `idx_harvest_payload_refs_key (blob_key)` | `harvest_payload_refs_pkey (blob_key, workflow_exec_id)` | `insert_payload_refs`, per offloaded payload |
| `idx_harvest_completion_deliveries_exec (workflow_exec_id)` | `harvest_completion_deliveries_unique_target (workflow_exec_id, callback_index)` | enqueue at each terminal, and each outcome `UPDATE` |
| `idx_harvest_start_throttle_bucket (bucket_key)` | `idx_harvest_start_throttle_bucket_deferred (bucket_key, deferred_at)` | throttled start defer |
| `harvest_calendar_exclusions_name_idx (calendar_name)` | `harvest_calendar_exclusions_unique (calendar_name, excluded_date)` | admin only |

None of the four backs a constraint. No Rust or TOML source names them.

## Fixture

Seeded with `setseed(0.2026)`:

* 300,000 executions.
* Payload refs per run: 55% none, 30% one to four, 15% five to 40. Keys
  are `sha256:<64 hex>`. 8% of the keys come from an earlier run.
* 120,000 completion deliveries on 20% of the runs, 90% `DELIVERED`.
* Retention removed the oldest 15% of the runs with no vacuum. So 15% of
  the tuples of each fixture table are dead. Autovacuum is off on the two
  fixture tables to keep that ratio.

Two databases come from one template: `ledger_a` keeps the schema as
shipped, and `ledger_b` drops the two measured indexes. The same statement
files ran against both. The full fixture SQL and the raw output are in
issue #2795.

## Measurement

`pg_stat_statements`, one session, the same fixture.

**`insert_payload_refs` shape.** 2,000 autocommit
`INSERT … VALUES (…) ON CONFLICT DO NOTHING` statements, one to four rows
each:

| | as shipped | key index dropped | Δ |
|---|--:|--:|--:|
| WAL bytes, after `CHECKPOINT` (4,349 rows) | 57,961,082 | 34,508,330 | **−40.5%** |
| WAL full-page images | 9,184 | 5,343 | −41.8% |
| WAL bytes, second pass, no checkpoint (4,325 rows) | 57,847,418 | 34,415,087 | **−40.5%** |
| buffers (hit + read) | 102,943 | 83,963 | −18.4% |

The second pass shows that the full-page image cost is steady. It is not a
spike after a checkpoint.

**Completion deliveries:**

| | as shipped | exec index dropped | Δ |
|---|--:|--:|--:|
| enqueue `INSERT`, 2,000 rows, WAL bytes | 11,797,382 | 9,058,613 | **−23.2%** |
| outcome `UPDATE`, 2,000 rows, WAL bytes | 12,145,080 | 9,372,649 | **−22.8%** |
| outcome `UPDATE`, buffers | 34,480 | 28,342 | −17.8% |
| HOT updates | 0 / 2,000 | 0 / 2,000 | |

**Readers**, `EXPLAIN (ANALYZE, BUFFERS)` total buffers:

| Reader | as shipped | dropped | index after the drop |
|---|--:|--:|---|
| `blob_key_still_referenced`, shared key | 5 | 5 | primary key, index-only scan |
| `blob_key_still_referenced`, absent key | 4 | 4 | primary key, index-only scan |
| `batch_blob_keys_still_referenced`, 40 keys | 192 | 192 | primary key, bitmap |
| `batch_blob_keys_still_referenced`, 1,000 keys | 4,710 | 4,710 | primary key, bitmap |
| `load_payload_refs_for_keys` `FOR SHARE`, 40 / 1,000 keys | 224 / 5,433 | 224 / 5,433 | primary key, bitmap |
| single key, generic plan | 5 | 5 | primary key |
| deliveries by execution (erasure, rebalance) | 4 | 4 | `unique_target` |
| retention delete by execution | 7 | 7 | `unique_target` |

The split between hits and reads moves with the cache state. The totals do
not.

## Equivalence

Digests of the sorted result sets match on both databases: the single-key
check, the 40-key and 1,000-key batches, `load_payload_refs_for_keys` with
1,000 keys, the whole refs table, the deliveries of 100 runs, and all
104,000 deliveries by natural key. An index drop changes only plans, and
the reader table shows which index takes over.

The [Ledger plan pages](ledger/plans/README.md) name the covering index for
each statement that named a dropped one. A generic plan with sequential
scans off keeps the same scan type for each of them.

## Lock cost

None of the four tables is hot. A plain `DROP INDEX` takes
`ACCESS EXCLUSIVE` on its table for a short time, and `lock_timeout` bounds
the wait. On the fixture, `DROP INDEX CONCURRENTLY` took 11 ms and 2 ms.
The migration header gives the out-of-band recipe for a large deployment.
The `down.sql` rebuild of the key index took 1.6 s with `CONCURRENTLY`.

## The gate

`redundant_prefix_index_tests` reads the catalog of a migrated database. It
fails on any index of this shape, so a new migration cannot add one back.
A second test plants a probe table, and checks that the catalog query flags
a plain prefix and spares a unique, partial, `INCLUDE`, expression, sort
order or operator class variant.

The SQLite store has none of the four tables, so it needs no change.
