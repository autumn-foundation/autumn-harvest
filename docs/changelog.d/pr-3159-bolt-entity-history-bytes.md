## Bolt — count only the new events of a resident entity cycle (issue #1975)

`HistoryMatcher::loaded_bytes` serialized every loaded event on each call.
An entity calls it once per cycle from `checkpoint_due`, so a keyed entity
on `SqliteRuntime` serialized its whole history twice per op. A lent
matcher now keeps the byte count of the events that it counted, and a
resident cycle counts only its new events. An owned matcher counts all its
events, as before. A view cut and a failed reclaim drop the count. Each
count is the same as before, so no checkpoint decision changes.

The new bench `entity_decision_profile` (autumn-harvest-sqlite) measures
it: -26.33% `Ir` at N=400, -24.31% at N=200, and -15.78% heap bytes at
N=200. See `docs/performance-entity-history-bytes.md`.
