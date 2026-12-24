# Hot path audit: claims on demand (follows issue #2693)

A worker runs two claim loops by default. That default is older than the
[batch claim](performance-claim-batch.md). This audit measures what the
second loop does now that one statement can take eight rows.

> **This is a reference measurement, not an SLO.** It comes from one 4-core
> box with the database, the worker and the load generator on it.
> Reproduce it before you design against it.

## TL;DR

* **Two loops split one batch into two statements.** Each loop took its
  share of the free slots, one half. A statement for eight rows costs about
  1.2 times a statement for one row, so two claims of four cost more than
  one claim of eight.
* **One claim now asks for every free slot, up to the batch cap.** A second
  loop runs only when a claim found rows and half a batch of slots is still
  free.
* **With 1 ms of network round trip, a worker of default size runs 1.14
  times as fast.** The median of six pairs moves from 89.5 to 98.9
  workflows/s. The new build is faster in six of six.
* **On loopback the same worker runs 1.07 times as fast**, in six of six
  pairs. A worker with 64 workflow slots shows no gain.
* **The read of new events now keeps its cached plan.** Its old text made
  Postgres plan it again on 37,000 to 42,000 of 72,000 calls in some runs.
  See [the read of new events](#the-read-of-new-events).

## The claim rule

A batch claim takes the free permits of the scarcer kind, up to the cap. It
rounds down to 2, 4 or 8. The claim loops no longer divide the permits.

After each claim, the loop decides whether it wakes a peer:

| Claim | Wakes a peer |
|:--|:--|
| Found no row | No |
| Found a row, one row per claim | Yes, as before |
| Found rows, in batches | Only when half of the batch cap is free, for one kind |

With fewer free permits, a peer could only take a part of the next batch.
With more, one loop is the limit, and two claims in flight help.

**A short batch wakes a peer too.** An earlier form of the rule read a short
batch as an empty queue. That is wrong. A concurrency key can cut the batch.
Rows that this worker cannot claim can fill the claim window. Another shard
can hold rows.

**A follower hands over.** A follower that stops for permits makes the
leader poll once more. The leader can sit in its idle wait at that time,
because its own claim saw only rows that the follower had locked. Without
the hand-over, the rows that are left wait for the next NOTIFY or for the
poll interval.

**A tuned worker keeps one permit free.** The
[slot tuner](operations/adaptive-slot-tuner.md) shrinks a pool with a free
permit. A poll that holds every permit of an idle pool makes the shrink
queue. The slot gauges then read the queued permit as a slot in use.

`formal/verus/src/claim_batch.rs` proves the bounds. Each allowed kind has a
permit for each row. An empty claim wakes no loop. A batch claim wakes a
loop exactly when half a batch of permits is free.

A worker with `with_claim_batch_max(1)`, queue weights, fairness keys or
priority ageing claims one row per statement. It keeps the earlier rule.

## The read of new events

A resident workflow reads only the events after its last decision. The
function is `load_history_since_inflated` in `store.rs`:

```sql
SELECT ... FROM harvest_events
WHERE workflow_exec_id = $1 AND event_id >= $2 ORDER BY event_id
```

Postgres keeps a generic plan only when its estimate is not above the mean
estimate of the plans with bind values. For one open bound with no value,
the planner assumes a third of the rows of the run. The real read returns
one or two. So the generic plan can look worse, and Postgres then plans the
statement again on each call.

A range with two bounds has a small default estimate. The read now adds
`event_id <= 2147483647`, the largest value of the column. The bound removes
no row.
[`plan-choice.sql`](perf-artifacts/claim-demand/plan-choice.sql) counts the
plans of 2,000 reads of short tails:

| Text | Planned with values | Generic plan |
|:--|--:|--:|
| One bound | 2,000 | 0 |
| Two bounds | 5 | 1,995 |

**The old cost depends on the table statistics.** Three censuses of 10,000
workflows planned the old text 37,187 to 42,128 times in 72,000 calls. That
was 3.9 s to 5.1 s of planning for 1.1 s to 1.2 s of execution. The paired
census below planned it 138 times in 28,800 calls. The new text never
depends on it.

## Measurements

Host: 4 logical CPUs (Intel Xeon), 15 GB. PostgreSQL 16.16 on the same host,
with `fsync = off`, `synchronous_commit = off` and `max_connections = 200`.
The base is `trunk-dev` at `c4da5ee`, with the bench knob for worker slots.
Measured on 2026-12-24.

Each row has six alternating pairs of the two builds. Each run completes
2,000 workflows of the `throughput` cell of `e2e_bench` at one shard, with
the default batch cap. The rate is the middle half of the completions over
the measured window. The medians are in workflows/s.

| Round trip | Slots, workflow / activity | In flight | Before | After | Median of the per-pair ratios | Pairs faster |
|:--|:--|--:|--:|--:|--:|--:|
| 1 ms | 8 / 16 | 32 | 53.8 | 58.0 | 1.08 | 6 of 6 |
| 1 ms | 20 / 50, the default | 80 | 89.5 | 98.9 | 1.14 | 6 of 6 |
| loopback | 8 / 16 | 32 | 178.8 | 186.2 | 1.07 | 5 of 6 |
| loopback | 20 / 50, the default | 80 | 215.6 | 226.8 | 1.07 | 6 of 6 |
| loopback | 64 / 128 | 256 | 256.1 | 255.8 | 0.99 | 2 of 6 |

- **The 1 ms rows matter most for a real deployment.** A database on another
  host has a round trip. A proxy adds it here
  ([`delay-proxy.rs`](perf-artifacts/claim-demand/delay-proxy.rs)). Each
  claim then costs several round trips, so fewer claims save more time.
- **The 64 / 128 worker does not change.** It has free slots after most
  claims, so both loops still run. The ratios span 0.92 to 1.04, which is
  the noise of this box at that load.

**Statement census.** One `pg_stat_statements` run of 4,000 workflows on
loopback with the 8 / 16 worker. The run also counts its warmup:

| | Before | After |
|:--|--:|--:|
| Claim statements | 22,107 | 18,180 |
| Rows per claim statement | 1.54 | 1.93 |
| Execution time of the claims | 12.4 s | 10.1 s |
| All statements | 902,264 | 866,113 |
| Execution time of all statements | 46.2 s | 41.7 s |

To reproduce a row, build `e2e_bench` on both trees. Then run
[`paired.sh`](perf-artifacts/claim-demand/paired.sh).
`HARVEST_BENCH_WORKER_SLOTS` sets the slots, for example `20x50`. The base
needs that knob too.

## What this audit did not change

- **The activity path still reads the history twice.** It reads
  `max(event_id)` once per task and the pending state in a second query.
- **Executor startup of the writes on hot tables.** Each index of a hot
  table costs setup time on each write.
- **The round trips of a decision.** At 1 ms the small worker falls from
  186 to 58 workflows/s. Fewer round trips per decision are the next large
  gain for a remote database.
- **The SQLite backend has no change.** It reads no claim knob, and it has
  no plan cache that chooses between two plans.
