### Added

- Stored DAGs: a node can have an `id` (issue #3235). Two nodes can then run
  one activity, for example a generic HTTP or SQL step. The node dispatches
  `<activity>@<id>`, and the Postgres and `SQLite` workers run the activity
  under that name. History and replay do not change. A pause, a rate limit
  and a circuit breaker match the full dispatched name. See
  `docs/stored-dags.md`.
