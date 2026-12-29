# DESIGN-3195: control file takeover across hosts (SQLite slot fleets)

Issue #3195, section "Several hosts", first item: "The control Harvest file
has no takeover across hosts. Each host drives the control file of its own
volume."

## Facts

- A slot fleet with ownership has one control database that every host
  shares, and one control Harvest file on each volume. Each host drives
  the control file of its own volume. A sibling process of the same volume
  stands by and takes the file over when the lock frees (`stand_by_until`).
- The control file holds the runs with no slot, the code schedules that
  do not move to slot files, the API tokens, the management audit log, the
  sampling store and the connector dead letters.
- So a run, a token or an audit row of one host is not visible on another
  host. When a host dies, its control file stops with it.
- Postgres keeps all of this on the one default shard. Each process reads
  and writes it. The shard has its own high availability.
- The inbox rows of a control file carry the key of its volume
  (`front::control_key_of`). A host drains only the rows of its own control
  file.
- The cross-host read path is one forward op, `owned_reads::ReadFile`. It
  forwards when the handle is `of_another_host()`. The fan-out reads the
  control shard locally today. A route that calls `HarvestSqlite::read`
  with a closure reads the local file. About 110 call sites do this.

## Decision (proposed)

One control file for the fleet, opt in with `[harvest.sqlite]
shared_control = true`. It needs ownership and a tenant replica. The
default stays one control file per host.

1. **Owner.** The host that holds the routing slot of the default shard
   (`slots[0]`, the control slot) drives the control file. Each other host
   stands by.
2. **Replica.** The control file ships under the root `control` of the
   fleet replica, under the epoch of the control slot. `ship_before_ack`
   covers it too.
3. **Fence.** The control file opens behind the write fence of the control
   slot. A commit after the loss of the slot rolls back.
4. **Takeover.** The standby loop of each host also checks the control
   slot. A host that gains it restores the control file from the newest
   epoch of the replica, then drives it through the same path as a sibling
   takeover.
5. **Demotion.** A driver whose fence refuses a commit stops the driver,
   its pumps and its connectors, and stands by again.
6. **Writes of another host.** A standby host has a front handle of the
   control file, `of_another_host()`. Its writes go through the inbox with
   the shared key `control`. Only the driver of the control file drains
   that key.
7. **Reads of another host.** The fan-out routes the control shard to that
   front, so each `observe_read` forwards. Each other read of a standby
   host reads a follower copy. The host restores the copy from the replica
   at each tick. A read there can lag by up to `rpo_secs` plus one tick.
   The guide states it.
8. **Tokens and audit.** These move to the control database, as the
   admission gates did. Each host then checks the same tokens. This
   changes which host accepts a token, so the user decides it.
9. **Opt in on a fleet that runs.** The first boot with `shared_control`
   keeps the control file of the owner of the control slot. A standby host
   refuses to boot while its own control file holds a run that is not
   terminal or a schedule of its own. The error names the file.

## Stages

| Stage | Scope | Test first |
|---|---|---|
| 1 | Setting, owner, replica, fence, takeover on gain | A run of the control file goes on after its host dies |
| 2 | Demotion on loss | A host that lost the control slot commits nothing and stands by |
| 3 | Forwarded writes and fan-out reads of a standby host | A write on a standby host lands in the control file of the owner |
| 4 | Follower copy for the other reads | A read on a standby host sees a write after one tick and `rpo_secs` |
| 5 | Tokens and audit on the control database | A token made on one host works on another |
| 6 | Opt-in checks and guides | A standby host with a live run of its own refuses to boot |

## Rejected

- **Forward each read.** A closure does not cross hosts. Each of about 110
  read sites would need its own forward op.
- **Several control files, each taken over.** A run of a control file has
  no host in its id, so no host can find a run of another control file.
  This keeps the gap that the issue names.

## Stage 1 build notes (working notes, 2026-12-28)

- Local branch `takeover-local` (from the PR 3208 head). Rebase onto trunk-dev after PR 3208 merges, then push to `claude/project-thread-cof1lj`.
- Mark chose the opt-in shared control file (decision card, 2026-12-28).
- Replica primitives: `autumn_web::replication::engine::Replicator::new(settings, destination, status).with_epoch(e)` and `.tick()`; `autumn_web::replication::restore::{plan, apply}`. The slot `Replicas` in `src/sqlite/replica.rs` is tied to the tenant database identity, so the control file gets its own small shipper (root `<tenant replica root>/control`).
- Takeover hook: `open_control` returns `ControlOpen::Sibling` when this host does not own the control slot, so `stand_by_until` retries each tick. Add the restore before `Driver::open` when the replica holds a newer epoch.
- Fence: `super::fence::FleetWriteFence` on the control slot epoch.
- Test home: `tests/sqlite_plugin_fleet_takeover.rs` (in-process hosts, `Options::after_the_lease()`).

## Stage 1 status

Built: the `shared_control` setting (file, env, `TenantReplica::share_control`),
the boot check, the control file shipper and restore (`replica/control.rs`),
the fence of the control slot (`FleetWriteFence::of_slot`), and the takeover
through the standby loop (`ControlBoot::take_shared`). Test:
`a_shared_control_file_moves_to_the_new_owner_of_its_slot`.

Stage 2 built: `ControlBoot::share_until` watches the fence. A host that
loses the slot clears the control cell (`ControlCell`, which replaced the
`OnceLock` of the control handle), drops the control shipper, and stops the
control driver and its loops (`stop_control_parts`). It then waits for the
slot again. Test: `a_host_that_loses_the_control_slot_lets_the_control_file_go`.

Known limits until later stages: control routes on other hosts use their own volume (stages 3 and 4); the
close ships before the control driver stops, so the last writes of a clean
shutdown can stay local until the next owner.

## Carried over from PR 3208 review (fourth round)

- Done: a write forwarded through the inbox that fails its replica ship
  keeps `NotDurable` on the wire (`Refusal::NotDurable`), so the `503` keeps
  `Retry-After`.

## Stage 5 status

- Done in PR 3237: with `shared_control`, the token, audit and sampling
  stores open on the shared control database (`control_store_path`). Rows
  in an older control file do not move.
