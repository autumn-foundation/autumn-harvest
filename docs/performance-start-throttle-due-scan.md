# The start-throttle scanner read the whole backlog on each tick (issue #2835)

🎯 **Workload.** The timeout loop of a worker calls
`throttle::fire_due_throttled_starts` on each tick, every 500 ms by default.
The tick runs one due read, in `fire_due_on_conn`, which picks at most 100 deferred starts and at
most 10 of one throttle key. A deferred start can fire when the token bucket
of its key holds a token. A start past its `schedule_to_start` deadline times
out, with or without a token.

💡 **Cause.** The old read joined each row of `harvest_start_throttle` to its
bucket, then filtered on the token level. The level lives on the bucket, so
no index on the backlog can answer that filter. Each tick read every
deferred row. A throttled backlog spends most ticks with no token, so most
ticks read everything and fired nothing.

🔧 **Change.** The read starts at the buckets
([`throttle::due_rows_sql`](../crates/autumn-harvest/src/throttle.rs)):

1. It reads the buckets, and keeps each one that has a token and a pending
   row.
2. It takes the oldest 10 rows of each such bucket from
   `idx_harvest_start_throttle_bucket_deferred`. With 100 or more ready
   buckets, the oldest row of each one already fills the batch, so it takes
   one row for each bucket.
3. It takes the expired rows of the other buckets from a new partial index,
   `idx_harvest_start_throttle_expires_at`. Migration
   `20261230000715_harvest_start_throttle_expires_at_index` builds it.

The rank, the limits, the order and the row locks do not change.

📊 **Measurement.** `EXPLAIN (ANALYZE, BUFFERS)` of both reads on the same
data, on Postgres 16. "Buffers" is `shared hit` plus `shared read`. The
backlog has a cubic skew across its buckets, and a fifth of the rows carry a
deadline.

| backlog | rows | buckets | due rows | buffers before | buffers after |
|---|--:|--:|--:|--:|--:|
| waiting | 1,000 | 500 | 0 | 80 | 9 |
| waiting | 10,000 | 500 | 0 | 709 | 10 |
| waiting | 100,000 | 500 | 0 | 7,049 | 10 |
| draining | 1,000 | 500 | 100 | 250 | 663 |
| draining | 10,000 | 500 | 100 | 1,109 | 847 |
| draining | 100,000 | 500 | 100 | 7,549 | 1,820 |
| a fifth expired | 100,000 | 500 | 100 | 7,549 | 7,221 |
| every bucket ready | 100,000 | 500 | 100 | 7,549 | 4,420 |
| 100,000 buckets, all ready | 100,000 | 100,000 | 100 | 9,024 | 200,958 |
| 100,000 buckets, none ready | 100,000 | 100,000 | 0 | 8,524 | 1,431 |

"Waiting" has no ready bucket and no expired row. That is the normal state of
a throttled backlog, and its cost no longer grows with the backlog.
"Draining" has 25 ready buckets and 1% expired rows. "A fifth expired" is the
first tick after a long stop.

⚠️ **Where it costs more.** Two shapes read more buffers than before:

- A small backlog that drains. At 1,000 rows, the old scan was a few dozen
  pages. The new read does a few index probes for each ready bucket.
- Tens of thousands of ready buckets with a pending row in each. The read
  probes the head of every ready bucket, because the fair order needs the
  oldest head. At 100,000 such buckets a prototype run took 0.57 s, against
  0.34 s before. All of those buffers were cache hits. A tick fires at most
  100 rows, so this shape needs more ready keys than the scanner can drain.

✅ **Equivalence.** `the_due_read_picks_the_rows_of_the_old_read` compares
the rows of both reads, in order. It covers a ready bucket, an empty one, one
that refilled, a live override that adds or removes tokens, an override that
ended, and a missing bucket. It covers rows with no deadline, a future one
and a past one, and ties on `deferred_at`. It runs with 5, 40 and 2,000 keys,
so the batch is part full, full from several ranks, and full from rank 1
only. The capture repeats the comparison on each backlog above.

**One case differs on purpose.** A row whose bucket does not exist was always
a candidate. No debit can succeed without a bucket, so the row never fired.
It only took a place in each batch. It is now a candidate only when it is
expired. A later start of its key creates the bucket, and the row then fires.
`a_row_with_no_bucket_waits_and_still_expires` pins this.

💸 **Write cost.** Only a start with a `schedule_to_start` deadline enters
the new index. For 1,000 deferrals, half of them with a deadline, the WAL
grows from 551,748 to 570,980 bytes, or 3.5%. The build took 38 ms at 100,000 rows.

## SQLite

The SQLite store had the same read, and its expiry delete had no index. Each
drive scanned the held starts twice. The due read, `due_rows`, now steps through the
distinct keys of the held starts, with one index seek for each, and takes the
head rows of each ready bucket. `idx_harvest_start_throttle_expires` serves
the delete, `drop_expired`. A file gets the index at its next open.

In memory, with 100,000 held starts over 500 buckets, and SQLite 3.55:

| backlog | due read before | due read after |
|---|--:|--:|
| waiting | 58.5 ms | 0.7 ms |
| 25 buckets ready | 130.3 ms | 1.7 ms |
| every bucket ready | 264.0 ms | 15.5 ms |
| 100,000 buckets, none ready | 52.2 ms | 89.9 ms |
| 100,000 buckets, all ready | 278.9 ms | 408.4 ms |

One held start for each key is the worst case, as on Postgres: the walk then
does one seek for each row.

🔬 **Reproduce.**

```sh
HARVEST_TEST_DATABASE_URL=postgres://postgres:postgres@localhost:5432/postgres \
  cargo xtask perf start-throttle-due-scan
```

This writes the plans and the numbers to
[`docs/perf-artifacts/start-throttle-due-scan/`](perf-artifacts/start-throttle-due-scan/summary.txt).
