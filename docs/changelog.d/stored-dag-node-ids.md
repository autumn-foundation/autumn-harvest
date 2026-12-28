### Added

- Stored DAGs: a node can have an `id` (issue #3235). Two nodes can then run
  one activity, for example a generic HTTP or SQL step. The node dispatches
  `<activity>@<id>`, and the Postgres and `SQLite` workers run the activity
  under that name. History and replay do not change. A node shares the caps
  and the circuit breaker of its activity. A pause, a rate limit, an adaptive
  limit and a retry budget match the full dispatched name. See
  `docs/stored-dags.md`.
- DAG input templates (issue #3235). `DagTaskRef::with_input` and the
  stored DAG `with` field give a node a fixed JSON input. Strings in it read
  the DAG input and upstream outputs with `{{ input.a }}` and
  `{{ <node>.a }}` references. A template has no functions, so a render is
  pure. New: `dag_template`, `DagInputBinding::Template`,
  `DagBuildError::InvalidInputTemplate`.
  A `match` on `DagInputBinding` or `DagBuildError` with no wildcard arm
  needs an arm for each new variant.
