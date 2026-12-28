## SQLite management routes: full preflight, Postgres pause count, shape checks

`GET /admin/preflight` on SQLite now runs each Postgres check. It adds
`catalog_consistency`, `schedule_resolvability`, `retention_visibility` and
`history_ceiling_config`. The catalog, retention and history ceiling checks
share pure functions with the Postgres checks. A SQLite file has no grants,
so `writer_lock` adds a write probe: the driver makes a table in a savepoint
and rolls it back. A read-only mount now fails the check.

A queue pause on SQLite counts a held run at the events that make a Postgres
workflow task: a first drive, a staged signal, a due timer, an unread cancel
request, or a result as the newest event. Before, it counted only a first
drive and a staged signal. One difference stays and is documented: a drive
that reads a result and adds no command keeps the run in the count until
its next event.

Two Postgres answers changed to match SQLite:

- `GET /activities` and `GET /activities/{activity_name}` no longer list the
  reserved engine activities, such as the session activities. A hold on a
  reserved name still shows.
- `GET /calendars/{name}` lists `exclusion_dates` in date order.

Tests:

- `tests/support/wire_contract.rs` has shape checks for circuits, rate
  limits, gates, debounce and batches, scaling, queue coverage, fairness,
  preflight, usage, codec rotation, metrics, version gates, build routing
  and reachability, dead letters, calendars, the activity list, external
  hand-offs, fork, rerun, erase, legal hold, triage, update-with-start,
  queries, handlers and `openapi.json`. Each backend calls them.
- `admin_route_twins_integration.rs` holds Postgres twins with the names of
  the SQLite tests for circuits, gates, debounce and batches, batch start,
  handlers, update-with-start refusals, calendars, dead letters and
  `openapi.json`. Other twins are in `scaling_api_tests.rs`,
  `dag_retry_integration.rs`, `queue_pause_integration.rs` and
  `external_handoffs_integration.rs`.
- The SQLite rate-limit override test now has the name of its Postgres twin.
  The other SQLite reset, batch and update tests name the Postgres tests
  that they mirror.
