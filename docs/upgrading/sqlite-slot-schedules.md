# Code schedules in slot mode

This guide is for a SQLite app that runs `sqlite_slots(n)`, or that moves
to it. In slot mode the code schedules of the app now run on the slot
files, as each Postgres shard holds its own schedule rows. See
[Schedules in slot mode](../sqlite-plugin.md#schedules-in-slot-mode).

## What changes

- A workflow schedule runs on the default slot file. A DAG schedule runs on
  the home slot file of the DAG. An `all_writable_shards` DAG schedule runs
  on each slot file.
- The control file holds no code schedule. A runtime schedule that app code
  writes with `HarvestSqlite` stays on the control file.
- The probes of the synthetic canary stay on the control file, because
  `GET {api}/admin/canary` reads it.
- A schedule id off the default slot names its slot. Read the id from a
  route of the slot file. Do not compute it with `schedule_id(name)`.
- `GET {api}/admin/schedules` reads the control file. It does not list the
  code schedules of the slot files yet.

## The first boot in slot mode

The first boot in slot mode moves each code schedule off the control file:

1. The boot deletes the row on the control file. That delete commits first.
2. The slot file registers the schedule when it opens.
3. Each slot file that the schedule targets takes the pause, its reason and
   the override of the old row. An `all_writable_shards` schedule targets
   every slot, so each slot takes them. A slot takes them once, so a slot
   that opens again keeps a later operator change.

A crash between step 1 and step 2 can miss one fire. It never fires one
slot twice. The run counters, the last fire time and an exhausted run limit
do not move. They start again on the slot file. So a schedule with
`max_runs` can fire up to `max_runs` more times. Set a new `max_runs` or an
`end_at` with an override before the boot if that matters.

The old fires stay in the control file. Their runs, history and decisions
stay readable there.

## Before you upgrade

- Pause a schedule that must not fire during the move. The pause moves with
  it.
- A boot with the scheduler off moves no schedule. The move then happens on
  the first boot with the scheduler on.
- The build now refuses `all_writable_shards` on a workflow schedule, on
  each backend. Only a DAG schedule takes it.
