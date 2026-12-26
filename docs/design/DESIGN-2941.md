# DESIGN-2941: the remaining management routes on SQLite

Issue: #2941. Epic: #2019.

## Facts

The SQLite `HarvestPlugin` answers `501` on each route that it does not
serve. `every_unserved_postgres_route_is_in_the_allow_list` in
`crates/autumn-harvest-plugin/tests/sqlite_plugin/route_parity.rs` boots
SQLite and probes each route of `management_api_routes()`. It fails on a
`501` or `405` that `ROUTE_GAPS` does not list. It also fails on a stale
entry.

The SQLite runtime already keeps a breaker per activity, a token bucket per
rate-limit key, external handoffs, queries, updates and audit rows. Most
routes of this issue read or change that state through the same pure
builders and response types as their Postgres routes.

## Decision

Port the routes by area, in one module per area under
`crates/autumn-harvest-plugin/src/sqlite/`. Each module calls the same pure
builder and returns the same response type as its Postgres route. A
mutating route writes the Postgres audit operation.

The slices, in order of value:

1. Circuits and rate limits.
2. Activities, external handoffs, retry-now and fail-now.
3. The by-id, query and update handler routes.
4. Admission gates at each SQLite start producer.
5. The DAG patch, the DAG schedule kind, triage and legal hold.
6. The admin read models and replay diagnosis.

## Routes that another issue owns

Some routes need a table or a behavior that another issue builds. Their
entries in `ROUTE_GAPS` name that issue. They keep their `501` until it
lands. A degenerate answer for one worker would tell an operator that a
queue is covered when SQLite has no queues.

| Routes | Issue | Reason |
|---|---|---|
| `/admin/build-routing` and its children | #2948 | Build routing selects a worker for a task queue. SQLite has one worker and no task queues. |
| `/admin/queues/{queue_name}/fairness` and its children | #2948 | Fairness orders the claims of several workers on one queue. |
| `/admin/queues/{queue_name}/eligibility` | #2948 | Eligibility compares a queue with the labels of each live worker. |
| `/admin/tasks/{id}/eligibility` | #2948 | The same rule, for one task. |
| `/admin/queues/scaling` | #2948 | Scaling reads the backlog and the workers of each queue. |
| `/admin/queue-coverage` | #2948 | Coverage reads which worker polls each queue. |
| `PATCH /tasks/{id}` | #2948 | A priority orders the claims of a queue. The SQLite drain has no queue claim order. |
| `/admin/status` | #2949 | The status rolls up shard health and dead letters, which #2949 owns, and workers, which #2948 owns. |

## Circuits and rate limits

The circuit routes read the breaker registry of the runtime for each
request. They never cache it, because a registration rebuilds it. A forced
state holds dispatch on the next claim.

The rate-limit routes read `harvest_rate_limit_buckets`. A pacing override
sets a temporary refill rate and burst on a bucket. The claim applies the
effective rate. When an override ends inside an accrual interval, the claim
accrues each part at its own rate. Set and clear settle the tokens first.
SQLite has one shard, so `shard_count` is `1`.

## The stream hub and its wakes

SQLite has no `LISTEN`/`NOTIFY`. Each driver installs a progress sink on
its runtime, and the sink feeds the stream hub of the file. The runtime
gives the chunks of a cycle to the sink after its commit, so a rolled-back
cycle sends nothing.

- A live chunk goes on a bounded broadcast channel of its run. A slow
  reader loses the oldest chunks, and a publish never blocks the driver.
- A committed cycle with a durable chunk wakes the durable readers of the
  run once. The wakes before a wait merge.
- The end of the driver closes the hub. Each reader then sees the end, as
  a reader on Postgres sees a dropped `LISTEN` connection.

The progress stream routes run the producer loops of `stream_core` over a
SQLite source. `/stream` subscribes on the hub before its existence check.
`/stream/durable` subscribes before its state read, then reads the stored
chunks in pages. Each keepalive tick reads the state of the run, so a lost
wake costs one tick at most.

The hub reaches the readers of its own process only. Several writer
processes on one file need a wake that crosses processes. That is part of
#2948.

## Risks

- A forced breaker on Postgres changes the registry of the API process
  only. On a web-only node, the force does not reach a worker. SQLite runs
  the API and the drain in one process, so it does not have this problem.
- SQLite has no bucket GC yet. It stores `baseline_set_at` and
  `last_registered_at`, but no sweep reads them.
