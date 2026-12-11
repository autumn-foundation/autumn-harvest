## Activity start and finish read their own events, not the full history (issue #2784)

**Performance** (implemented): the start, the completion and the failure of an activity no longer load and decode the full history of the run under the execution row lock.

- **A narrow read.** A task row with an activity id reads the events of that id only, with their type and `name`, and `max(event_id)` of the run. No payload is decoded. A run of `n` sequential activities used to read about `3n²` rows across these writes. Each write now returns at most a few rows.
- **The same answers.** `pending_activity_from_events` returns the id, the `None` and the errors of the full scan. A proptest checks the two over random histories, built from the stored JSON of each event.
- **A task row with no activity id** still loads the full history, because it matches its schedule by name.
- **No migration, no new index.** Without an index the read still visits each heap page of the run. [`docs/performance-activity-pending-read.md`](../performance-activity-pending-read.md) measures a partial index that makes it flat, and its WAL cost.
- **Not changed.** The timeout enforcer and the session paths keep their full history loads. The second full read of a cold decision (`DESIGN-2257` idea B12) is a separate change.

**Tests.** `activity_history_read_tests` counts decodes with a counting codec. Before the change the start and the failure each decoded 42 payloads on a run with 20 completed activities. After it they decode none. The same suite pins the terminal, mismatched-name, unscheduled and by-name outcomes.
