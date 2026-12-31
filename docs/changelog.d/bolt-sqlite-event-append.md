## Bolt — an event append on SQLite parses no JSON for another event type

Each append to `harvest_events` on SQLite ran four rules that read the event
type: the two triggers of `harvest_external_outbox_pending`, its outcome index,
and the entity state trigger. Each rule parsed the whole event, and three of
them built a temporary B-tree. Each rule now tests the start of the text first.
The recorded events and the projections do not change.

The first open of an older file replaces the index and the triggers. It scans
the events of the file once to build the index again.

Bench `runtime_throughput_profile`, one run of three activities in memory:
-23.61% `Ir` (callgrind), -68.34% heap bytes (dhat). See
`docs/performance-sqlite-event-append.md`.
