## SQLite parity — the worker registry (issue #3195)

Closes the "Workers and the registry" items of issue #3195 on the SQLite
backend. The issue stays open for its other sections.

- `GET /workers/{id}` names each task market row that the worker holds, so
  a serving process names its remote tasks, as a Postgres worker names its
  claimed rows.
- `GET /admin/metrics` renders the signals of `GET /admin/queues/scaling`.
  `harvest_queue_active_workers` counts the live workers of the registry,
  not a fixed `1`, and the counts read each file.
- Each process records the outcomes of the tasks that it runs in a
  `TaskOutcomeWindow`. The heartbeat writes it to the new `task_stats`
  column with a cohort key, and the workers block of `GET /admin/status`
  lists outliers. Only the process that ran a body counts it. The engine
  gets the window through `SqliteRuntime::set_task_outcomes`.
- The new `every_queue` column marks a driver with no task market whose
  queue list comes from the code. Queue coverage, the scaling signals and
  the unserved-queue warning count it as a cover of each queue.
- The diagnosis reads the builds of a market row. A remote task or
  decision pinned to a build that no live process runs reports no worker.
  A compat pair counts as cover.
- Each heartbeat sets the `harvest_worker_outlier` gauge of the process,
  as the Postgres heartbeat does.
- New twins of the Postgres replica tests: the breaker of the driver is no
  block while a peer serves the queue, and a front reads no breaker as a
  block. The rolling deploy and off-build rate tests do not apply: a market
  row keeps its frozen requirement, and the file of the run admits each
  remote start with its own rate rule.
- `harvest_fleet_workers` gains `every_queue` and `task_stats`. An open
  adds a missing column, and tolerates a sibling that adds it first.

Tests: `task_outcomes` (engine window), `status_parity` (outliers),
`queue_admin_parity` (metrics, coverage of an every-queue driver), and
three new `sqlite_plugin_processes` twins (build-pinned task and decision,
worker detail of a serving process). The process twins fail without the
fix.
