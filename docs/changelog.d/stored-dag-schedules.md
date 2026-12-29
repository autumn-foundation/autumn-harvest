### Added

- Runs by name and schedules for stored DAGs (issue #3258). The workflow
  type `harvest_stored_dag@<name>` runs the active version of the stored DAG
  `<name>`. The run reads the version through the activity
  `harvest_stored_dag_resolve`, and history records it. So a schedule of that
  type runs the version that is active at each fire, and an activation needs
  no restart. Each name is its own workflow type, with its own schedule row and
  run list. New: `workflow_table` (`WorkflowTable`, `stored_dag_workflow_type`),
  `stored_dag::{StoredDagSource, ActiveDagSource, PgDagSource,
  resolve_activity_info}`, and `ActiveDagSource` for `SqliteDagStore`.
  `HandlerRegistry::workflows` is now a `WorkflowTable`, which reads like the
  `HashMap` it replaces. See `docs/stored-dags.md`.
