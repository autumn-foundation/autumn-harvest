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
- `GET {api}/admin/schedules`, `GET {api}/admin/schedules/herd` and
  `GET {api}/admin/schedules/decisions` read every slot file and the control
  file. So they show the code schedules of the slot files.

## The first boot in slot mode

The first boot in slot mode moves each code schedule off the control file:

1. One transaction on the control file copies the pause, its reason and the
   override of each old row into a handoff row, and deletes the old row.
   The moves of one boot commit in one transaction.
2. Each boot reads the handoff rows of the control file before any slot
   file opens. A standby process waits for the moves first: see
   [Two processes at the first boot](#two-processes-at-the-first-boot).
3. The slot file registers the schedule when it opens.
4. One transaction on each slot file that the schedule targets applies the
   pause, its reason and the override, and records the take. An
   `all_writable_shards` schedule targets every slot, so each slot takes
   them. The slot driver starts after this step.

A crash at any step loses no operator state. The handoff row stays on the
control file, so the next boot does the steps that remain. A slot takes a
move once. So a slot that opens again, or a restart, keeps a later operator
change on that slot. A slot that a later widening adds is no target of the
move, and it takes the code value.

The handoff rows stay on the control file after the move. Each slot records
its take, so a kept row changes nothing. The control file cannot read every
slot file, so it cannot tell when the last target took a row.

The move never fires one slot twice. A crash between step 1 and step 4
delays the schedule until the next boot. The new row then fires first at
its first slot after that boot, so a slot in the gap does not fire. The run
counters, the last fire time and an exhausted run limit do not move. They
start again on the slot file. So a schedule with `max_runs` can fire up to
`max_runs` more times. Set a new `max_runs` or an `end_at` with an override
before the boot if that matters.

The old fires stay in the control file. Their runs, history and decisions
stay readable there.

## Two processes at the first boot

Two processes can boot on one slot fleet root at the same time. One takes
the lock of the control file and moves the code schedules. The other boots
as a standby, and it can see that lock before the move commits. So the
slot files of the standby do not open until the handoff commits:

- The standby reads the control file again and again, with a pause of up
  to two seconds. A read error does not end the wait. A wait of more than
  30 seconds logs a warning.
- The handoff is complete when the control file holds no row of a code
  schedule of the slot files. A handoff of an earlier boot does not count,
  because a later boot can still move a row. App code can write such a row
  on the control file after a boot.
- An owner with the scheduler off moves the rows too. So a standby with
  the scheduler on does not wait for it.
- A takeover of the control file by the standby moves the rows too. So
  the wait also ends when the first process dies.
- An owner of another build can keep a row that the standby moves. One
  case is a new code schedule with the name of an old row. The standby
  then waits until the owner restarts on the new build or dies.
- A shutdown of the app during the wait fails the boot. The shutdown
  signal ends the wait also while the startup hooks run.
- A slot file never runs a moved schedule with the code values while the
  handoff set is not loaded. Its open fails, and the next open tries again.

## Before you upgrade

- Pause a schedule that must not fire during the move. The pause moves with
  it.
- A boot with the scheduler off moves the code schedules too, but it
  registers none. Their state waits in the handoff rows. The slot files
  take it at the first boot with the scheduler on.
- The build now refuses `all_writable_shards` on a workflow schedule, on
  each backend. Only a DAG schedule takes it.
