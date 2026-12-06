## Activity pending read: a partial index (issue #2784)

**Performance** (implemented): the pending read of an activity start, completion and failure now seeks an index. Its cost no longer grows with the history of the run.

- **Migration `20261204145925_harvest_events_activity_pending_index`.** A partial expression index, `idx_harvest_events_activity_pending`, on `harvest_events (workflow_exec_id, (event_data #>> '{data,activity_id}')) WHERE event_type IN ('ActivityScheduled', 'ActivityCompleted', 'ActivityFailed', 'ActivityTimedOut')`. The build is guarded: it accepts a valid prebuilt index with the same definition, and raises an error otherwise. The migration header gives the `CONCURRENTLY` recipe for a large table.
- **Read.** On the issue fixture, the read of a 200-activity run fell from 606 buffers to 5, in the generic plan that the worker caches.
- **Write.** Two index entries for each activity, about 360 WAL bytes, or about 9% more WAL on activity events. `ActivityStarted` and the other event types write no entry.
- **Layouts.** `harvest partition enable` replays the index on the partitioned parent.
- No column change, no data migration, no `WorkflowEvent` variant, no replay impact.

**Tests.** `activity_history_read_tests::the_pending_read_seeks_the_activity_pending_index` plans the exact statement text of the read and asserts that each scan of `harvest_events` seeks the index. It runs on the flat and the partitioned layout. Measurements: [`docs/performance-activity-pending-read.md`](../performance-activity-pending-read.md).
