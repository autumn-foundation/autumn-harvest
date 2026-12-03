# Activity start and finish: a narrow pending read (issue #2784)

Three activity writes ask the same two questions under the execution row
lock. Is the activity of this task still pending? What is the next event id?

- `append_activity_started_if_pending` (the start),
- `finalize_activity_completion_write` (the completion),
- `finalize_activity_failure_write` (the failure).

Each one loaded the full history of the run and decoded every event through
`PayloadCodecs::decode_event`. Activity `k` of a sequential run read about
`3k` events at its start and `3k` at its completion. A run of `n` activities
therefore read about `3n² + 2n` rows under that lock. Issue #2784 measured
this cost with `pg_stat_statements`.

## Change

A task row with an activity id now runs two narrow reads after the row lock:

- `load_activity_events` reads the events of this activity id only. It
  selects the event type and the `name` field. It decodes no payload.
- `load_next_event_id` reads `max(event_id)` of the run through the unique
  `(workflow_exec_id, event_id)` index.

`pending_activity_from_events` gives the answer and the errors of
`pending_activity_id_for_task`. A proptest
(`worker::tests::pending_activity_read`) checks both over random histories.
It builds the narrow rows from the stored JSON of each event, as Postgres
reads them.

A task row with no activity id still loads the full history. It matches its
schedule by name, and only rows older than activity ids on task rows lack
one.

The stored `activity_id` and `name` fields are readable without a decode.
No payload codec encodes them. The usage report reads the same path, and
`idx_harvest_events_activity_started_lookup` indexes it.

## Measurement

**Fixture.** The seeded history fixture of issue #2784: 3,000 runs of 10, 50
and 200 sequential activities, 722,740 events, interleaved in time order, on
Postgres 16.15. Each figure is one warm `EXPLAIN (ANALYZE, BUFFERS)` of a
prepared statement. The probe looks up the last activity of the run.

| Run size | Full history read | Narrow read, no new index | Narrow read, partial index | `max(event_id)` |
|--:|--:|--:|--:|--:|
| 10 activities | 37 buffers, 31 rows | 34 buffers, 2 rows | — | 4 buffers |
| 50 activities | 158 buffers, 151 rows, 1.22 ms | 155 buffers, 2 rows, 0.27 ms | — | 4 buffers |
| 200 activities | 609 buffers, 601 rows, 4.79 ms | 606 buffers, 2 rows, 1.27 ms | 5 buffers, 0.07 ms | 4 buffers |

**Decodes.** `activity_history_read_tests` counts codec decodes with a
counting codec. On a run with 20 completed activities, the start and the
failure each decoded 42 payloads before the change. They decode none after
it. The completion is the same.

## What this change does not do

Without an index, the narrow read still visits each heap page of the run.
The events of one run sit on separate pages, so its buffers stay linear in
history length. The change removes the row transfer, the payload decode and
most of the server time, not the buffer reads.

A partial expression index makes the read flat:

```sql
CREATE INDEX ... ON harvest_events
    (workflow_exec_id, (event_data #>> '{data,activity_id}'))
    WHERE event_type IN
        ('ActivityScheduled', 'ActivityCompleted', 'ActivityFailed', 'ActivityTimedOut');
```

On the fixture it takes 22 MB. On a bulk insert of 30,000 activity events it
adds about 9% WAL (45.7 MB and 44.2 MB with it, 42.0 MB and 40.6 MB
without). It is not part of this change. It needs its own migration, a
`CONCURRENTLY` build and an entry in the partitioned layout. The type list of
the narrow read is literal SQL, not a bind, so a generic plan can use such an
index.
