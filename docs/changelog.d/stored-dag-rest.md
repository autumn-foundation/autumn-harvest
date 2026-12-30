### Added

- Publish, activate and roll back stored DAGs over the management API
  (issue #3269). The new `stored-dags` feature of `autumn-harvest-plugin`
  serves `/stored-dags` on Postgres and SQLite: list, check, publish,
  versions, activations, activate and rollback. The writes need the admin
  scope and add `stored_dag.*` audit rows. The plugin registers the
  trampoline workflow, the resolve activity and a `StoredDagSource`. New:
  `stored_dag::{DagVersionStore, ExpectedActive, rollback_target}`, for
  `PgDagSource` and `SqliteDagStore`. See `docs/stored-dags.md`.

### Fixed

- The SQLite plugin start, fork and rerun routes accept a stored DAG
  workflow type `harvest_stored_dag@<name>` (issue #3265).
