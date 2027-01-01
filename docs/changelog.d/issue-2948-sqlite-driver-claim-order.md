## SQLite — a driver pass claims by priority and fairness key (epic #2019)

A SQLite driver pass now drives its runs in the Postgres claim order. The run
of the highest priority goes first. The priority of a run is the highest
priority of its `PENDING` tasks, so `PATCH /tasks/{id}` moves it too. Before,
a pass drove the runs in `exec_id` order, which was not even the start order.

`SqliteRuntime::set_fairness_keys(true)`, and the plugin with
`WorkerConfig::fairness_keys`, turn on the fair claim of the driver. The pass
then takes the runs of one priority by the fair lag of their key, and each
inline claim charges the key of its run in the claim transaction, with the
rules of `queue_fairness::FairClock`. The new table `harvest_fairness_state`
keeps the charges between passes. A queue with no `PENDING` task loses its
state, as on Postgres. The start order breaks each tie.

The order matters when a cap, a rate limit or a hold keeps a task back.
Tests: `driver_claim_order` (7 tests, one with a rate limit over many passes),
`drive_order::tests` (6 unit tests) and `the_open_sets_the_fair_claim`.
