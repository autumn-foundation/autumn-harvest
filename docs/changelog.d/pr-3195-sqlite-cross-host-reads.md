## SQLite fleet reads across hosts (issue #3195)

A host of a SQLite slot fleet now reads the slot of another host through
its owner. Before, about twenty fleet reads treated such a slot as a down
shard and answered `partial`.

- One generic read op, `owned_reads::ReadFile`, goes through the control
  inbox to the owner of each slot. The run list, the Vantage pages, the
  stalled and bloat lists, the dead-letter aggregate, the schedule and DAG
  lists, the herd forecast, the overrides, the usage and codec rotation
  reports, the version gate reports, the hold and handoff lists, the queue
  coverage and fairness reports, the shard health report and the status
  summary use it.
- The by-id schedule routes (`runs`, `decisions`, `preview`) forward their
  read to the owner of the slot. They answered `503` before.
- A fan-out write over `k` hosts that are down waits one deadline, not
  `k`. The first forward pings each other owner host at once.
- The unscoped change stream hears a run on another host. Each host adds
  the changes of its files to its row of `harvest_fleet_change_marks` on
  the control database. A stream reads the rows of the other hosts.
- The change stream hears a triage change or a search attribute upsert of
  a sibling process. Persistent triggers count such a change in
  `harvest_row_marks`, and a poll reads the count.
- The replay canary samples a run on another host. The owner of each
  file replays its sampled runs and answers the reports only, so no
  history crosses the inbox.
- The batch and sample history exports export a run on another host. The
  owner loads one history per answer. A history over 16 MiB of JSON fails
  its own run, so one answer on the control database stays bounded.

Tests: `sqlite_plugin_fleet_takeover` `host_reads` (each fleet read, the
run list, the by-id schedule routes, the change stream, the replay canary
and the history exports across two hosts) and `a_fan_out_over_two_down_hosts_waits_one_deadline`;
`sqlite_plugin_processes` `the_change_stream_hears_a_triage_change_of_a_sibling`.
