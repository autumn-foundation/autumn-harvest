## Bolt — a run that waits for a signal stays in memory on an empty wake

A resident workflow that waited for a signal was dropped by each wake that
brought no new event. The engine then replayed its whole history and ended at
the same wait. On `SqliteRuntime` each drive pass wakes each open run, so a
cron job paid one such replay per waiting run and pass. The run now waits
again, as a run that waits for an activity does. No event changes, on
Postgres or SQLite. A wait for a lone timer still replays.

`cron_fleet_profile` (autumn-harvest-sqlite), 3 cron jobs beside 20 waiting
runs of 24 steps: -35.99% `Ir` and -72.70% heap blocks. An entity that takes
200 ops, one per drive: -52.91% `Ir`, and now linear. See
`docs/performance-sqlite-cron-fleet.md`.
