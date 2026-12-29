### Added

- Built-in steps for stored DAGs (issue #3246). `harvest_sql` runs one
  statement on a database that the worker names, and `harvest_http` sends one
  request to an endpoint that the worker names. A stored DAG can then do I/O
  with no new compiled activity. The worker owns the connection strings, base
  URLs and credentials. `query` mode is read-only. A write or a `POST` never
  goes out again when its outcome is unknown. New features: `builtin-steps`
  and `builtin-http` in `autumn-harvest`, `builtin-steps` in
  `autumn-harvest-sqlite`. New: `builtin_steps` (`BuiltinSteps`,
  `PostgresTarget`, `HttpEndpoint`, `ReqwestTransport`) and
  `autumn_harvest_sqlite::builtin_steps::SqliteTarget`. See
  `docs/stored-dags.md`.
