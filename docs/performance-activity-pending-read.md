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

## The partial index

Without an index, the narrow read still visits each heap page of the run.
The events of one run sit on separate pages, so its buffers stay linear in
history length. The narrow read alone removed the row transfer, the payload
decode and most of the server time, not the buffer reads.

Migration `20261204145925_harvest_events_activity_pending_index` adds a
partial expression index that makes the read flat:

```sql
CREATE INDEX idx_harvest_events_activity_pending ON harvest_events
    (workflow_exec_id, (event_data #>> '{data,activity_id}'))
    WHERE event_type IN
        ('ActivityScheduled', 'ActivityCompleted', 'ActivityFailed', 'ActivityTimedOut');
```

**Read.** On the fixture, the read of the last activity of a 200-activity run
seeks the index for 5 buffers, down from 606. The check used a generic plan
(`plan_cache_mode = force_generic_plan`) of the exact statement text, because
the worker caches the statement as a prepared statement. The type list of the
read is literal SQL, not a bind, so the generic plan can prove the predicate.
`activity_history_read_tests::the_pending_read_seeks_the_activity_pending_index`
checks the same plan on each layout.

**Write.** The index holds two entries for each activity: its schedule and
its terminal event. `ActivityStarted` and the other event types write no
entry. On a bulk insert of 30,000 activity events (10,000 activities), WAL
grew from 42.0 MB and 40.6 MB to 45.7 MB and 44.2 MB over two runs each.
That is about 9%, or about 360 bytes for each activity.

**Size.** 22 MB on the 722,740-event fixture, with a 456 MB heap.

**Layouts.** `harvest partition enable` replays each index definition of the
flat table on the new parent, so the partitioned layout carries the index.
The migration header gives the out-of-band `CONCURRENTLY` recipe.
