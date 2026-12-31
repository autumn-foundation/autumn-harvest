### Added

- Vantage pages for stored DAGs (issue #3286), with the `stored-dags`
  feature, on Postgres and SQLite. Upload a JSON or YAML document, check
  it and see its graph, then publish and activate it. Each name has a
  versions page with activate and rollback buttons and the activation log.
  The forms use the write and the audit of the `/stored-dags` routes, with
  the source `ui`, and need an admin. See `docs/vantage-ui.md`.
