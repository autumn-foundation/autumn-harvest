## SQLite parity: run priority, fairness keys, task priority and eligibility (issue #3195)

Part of the issue #3195 follow-up to #2948. It closes the queue route and
claim order gaps of the SQLite backend.

- **Priority and fairness key.** A SQLite run takes `priority` and
  `fairness_key` from the start route, a batch item and `StartOptions`.
  The checks and refusal texts are the Postgres ones: a bad key, or a key
  on a throttled, debounced or batched start, is refused. Each activity
  task copies the run priority. A child and a successor keep the key and
  start at the default priority. A workflow retry keeps both. Schema: `harvest_executions.priority`,
  `harvest_executions.fairness_key` and `harvest_tasks.priority`, added to
  an older file on open.
- **Market claim order.** A published task or decision carries its
  priority, the fairness key of its run and the weight of that key in its
  file. With `fairness_keys` on, the task market claims by priority, then
  by the start-time fair lag of the key, as the Postgres fair claim does.
  The fair state lives in `harvest_fleet_fairness` on the control
  database. An idle queue forgets its state. `GET
  /admin/queues/{queue_name}/fairness` reports it in `state`.
- **`PATCH /tasks/{id}`** runs on SQLite with the Postgres body, codes and
  audit row, and updates a waiting market row. The new Postgres suite
  `task_priority_integration` pins the same behaviour.
- **Eligibility routes.** `GET /admin/queues/{queue_name}/eligibility` and
  `GET /admin/tasks/{id}/eligibility` run on SQLite. The reason rule, the
  diagnosis and the cross-shard merge moved into `assess_shard` and
  `merge_shards`, which both backends call. The route parity gap list is
  now empty.
- **ADR 0026, amendment 1.** Fairness weights and build routing stay in
  each Harvest file, as on Postgres shards. The market row carries the
  weight that the file resolved.

Tests: `claim_order` and `batch_start` (SQLite runtime), market
`claim_order_tests` (fair claim against the `FairClock` model),
`queue_admin_parity`, `eligibility_parity` and `route_parity` (plugin on
SQLite), `task_priority_integration` and `eligibility_tests` (Postgres).
