# ADR 0026: SQLite shards are fleet databases with one fenced driver each

## Status

Accepted. The owner accepted it on 2026-12-27. Issues #2949 and #2948,
epic #2019. It replaces the shared-file draft of the earlier plan for issue
#2948. Acceptance sets the design, not the build. Slot mode builds each
decision below. Decision 8 covers the control file across hosts only with
the opt-in shared control file, as the last paragraph of this section
states. Decision 9 is built as amendment 1 states it.

Tenant mode builds each decision that applies to a tenant file, with the
limits of decision 9. A per-tenant deployment has a task market on its
control database, with the queue rule of a single file.

Slot mode places each start on a slot file, from each start surface. It
routes an exec id, a by-id lookup and a route of one schedule to their
file. Code schedules run on the slot files. A list, the count, the admin
views and the reports read every file. A hold, the dead-letter routes and
the admin writes reach every file, and so does a batch operation. A search
reads every file. A runtime schedule lives on the control file, as
Postgres keeps an operator schedule on the default shard.

`HarvestPlugin::sqlite_tenant_replica` ships the slot files and the tenant
files, so a new owner restores a slot file from its replica. By default
the control Harvest file has no takeover across hosts. With
`shared_control = true`, one control file follows the control slot, and
its new owner restores it from the replica (`docs/sqlite-plugin.md`,
Shared control file). `docs/sqlite-backend.md` §12 lists the differences
that remain.

## Context

- Before this record, one SQLite file was one shard and one writer. The
  plugin then refused `all_writable_shards`, queues,
  `worker_enabled = false` and a second daemon on one file.
- Postgres shards with `ShardRouter`, and it fences each decision inside
  the commit ([ADR 0009](0009-decision-owner.md)). It routes workflow
  tasks and activity tasks by queue.
- The autumn-web fleet gives one file per tenant or per slot of 16384. It
  has a single-flight open, eviction, slot-range ownership with
  `FencingToken` epochs, and replication with `ShipFence`. It fences the
  open and the replica. It does not fence each commit.
- All processes on one volume share the owner id and the epoch of the
  fleet. `SLOT_COUNT` is a fixed 16384.
- SQLite has no row lock, and WAL has no atomic commit across files.
- The user direction: split by run shard. Queues stay a column. Build
  tenant mode and slot mode on the fleet and on `sqlite_per_tenant`. Add
  no Harvest-only shard set and no Harvest-only owner fence.
- The user decisions: placement hashes the pair of workflow name and
  workflow id, as `ShardRouter` does. Remote decisions are built. Tenant
  mode keeps one Harvest file per tenant, so writes run in parallel across
  tenants only. Multi-host takeover is built. The boot warns when
  ownership spans hosts without replicas, and refuses nothing new.

## Decision

1. **A Harvest shard is a fleet database.** Tenant mode uses the fleet of
   the app. Slot mode uses a named `harvest` fleet that joins the shared
   ownership. So the shard owner is the fleet slot owner, and the shard
   epoch is the fleet epoch.
2. **The slot set is `k * 16384 / n`.** A `ShardId` equals its slot.
   Placement uses the Postgres rules through the backend-neutral module
   `autumn_harvest::shard_rules`. Its `fleet_slot_shards` gives the slot
   set, and its `plan_start_shard` chooses the shard of each start.
   `UNENCODED` names the control file. A tenant file mints its routing
   slot.
3. **Each file stamps its slot, and its key name in tenant mode.**
   `SqliteRuntime::claim_shard` writes the stamp once, in
   `harvest_shard_identity`. A claim with another stamp is refused with
   `SqliteError::ShardMismatch`. A claimed file mints each exec id on its
   slot. A SQLite drive never reads the Postgres process router.
4. **Three fences guard each file.**
   - The open checks the epoch. A fenced open always records the fleet
     epoch in the file, with or without a replica. It refuses a file that
     records a newer epoch, before any write.
   - A commit hook asks the fence inside each `COMMIT`.
     `SqliteRuntime::open_fenced` installs it before the first write, so
     the schema step, the migration and the open reclaim pass through it.
     The plugin fence admits a commit while
     `FleetOwnership::epoch_for(slot)` equals the epoch of the open, and
     the fleet has not begun to close the database. A refusal turns the
     `COMMIT` into a `ROLLBACK`.
   - The `flock` on `<file>.lock` elects one driving process per file on
     one volume.
5. **A fenced driver stops.** Its runtime answers `SqliteError::Fenced`,
   and the plugin answers `421`, as the fleet does. The driver drops its
   warm history and its queued commands, and clears its registry slot.
   The plugin closes the tenant. The driver never retries at the stale
   epoch. Only a new open under a held epoch drives the file again.
6. **Only the driver writes a file.** Every other write goes through an
   inbox on the control database. The target file keeps an applied set.
7. **A cross-slot delivery uses an outbox.** The source file projects the
   pending row. A relay reads it, and the inbox delivers it. A slot that
   cannot be reached stays indeterminate. `target_unknown` waits for the
   Postgres grace window.
8. **Many processes share one volume.** The `flock` elects the driver. The
   control file has a standby driver. A sibling probe never blocks. A
   crash frees the `flock`, the wake row is due, and the open reclaim
   runs. Across hosts, the lease lapses, another host claims the slot,
   restores the file and reclaims. Each process watches
   `PRAGMA data_version` of the control database. A commit there wakes
   the inbox drain, the relay and each waiting front. The tick stays the
   floor.
9. **The registry and the task market live on the control database.**
   Queues stay a column in each file. A decision or a task of an unserved
   queue goes through the market. The driver applies a remote decision
   only on an unchanged history tail. Build routing and the fairness
   weights stay in each file. See amendment 1.
10. **`worker_enabled = false` gives a front process.** It drives no file.
11. **`shard_count` is a power of two.** A doubling keeps each slot. A
    narrowing and a mode change are refused.

### Amendment 1: weights and build routing stay in each file

The first text of decision 9 put the fairness weights and build routing on
the control database. The build keeps them in each Harvest file instead.

- Each file is one shard. A Postgres shard keeps its own weights and its
  own routing, so the admin routes keep one answer on both backends. A
  write reaches each file, and a write that misses a file answers `207`.
- The driver of a file resolves the claim order of a task when it
  publishes the task: the priority, the fairness key of the run and the
  weight of that key in the file. The market row carries all three.
- With `fairness_keys` on, a market claim orders by priority, then by
  the fair lag of the key. The fair state of each queue and key lives on
  the control database, in `harvest_fleet_fairness`, because the claims
  of every process share it.
- A weight write reaches a market row at its next publish. A row that
  waits keeps the weight that it carried.

A move of the weights to the control database would give a second store
of the same setting and a second write path. A per-tenant deployment has
no control-database market, so it would still need the per-file copy.

## Why it is safe

- **The open fence.** An epoch only grows. A file that records a newer
  epoch came from a newer owner, so an older open refuses it before any
  write.
- **The commit fence.** The hook runs inside `COMMIT`, not at statement
  time. A fence that closes after `BEGIN` still refuses the whole
  transaction. Each decision is one transaction in one file, so a fenced
  decision leaves no partial effect. The local lease of the fleet ends a
  third of its time before another host can claim the slot. So a stale
  host stops its commits first.
- **The refusal is final.** The hook remembers its first refusal. A
  runtime that met a closed fence never commits again, even when the
  fence opens. A new owner epoch needs a new open, and that open runs
  the normal reclaim.
- **The replica.** A write that slips past the fence, for example after a
  system suspend, stays in the local file. `ShipFence` never ships it, and
  the new owner restores from the replica.
- **The inbox.** A delivery id comes from the source history, so a
  delivery applies once. The applied set commits with the apply.
- **Remote decisions.** The driver applies a remote batch only when the
  last history sequence still equals the posted tail.
- **Activities.** They stay at least once, fenced by attempt and reclaims.

## Guarantees and limits

- On one volume, two processes never drive one file, and no committed
  write is lost.
- Across hosts, a stale commit never reaches the replica. A takeover can
  lose up to `rpo_secs` of acknowledged writes. This is weaker than
  [ADR 0009](0009-decision-owner.md), where Postgres loses none.
- Without a replica, a takeover across hosts starts from the local copy of
  each file, or from none. The boot warns when ownership is on and the
  tenant Harvest files have no replica. It refuses nothing.
- A stopped process keeps its `flock`, and its siblings share its epoch.
  This blocks its slots. It is a liveness limit, not a safety limit.
- The local lease of the fleet uses a monotonic clock that stops during a
  system suspend. A resumed host can commit locally for a short time.
  `ShipFence` keeps that write out of the replica.
- The control database is a shared dependency. Multi-host needs a control
  database that every host reaches.
- Payload orphan deletes stay off while ownership is on.

## Alternatives rejected

- A Harvest-only shard set or owner table. It would duplicate the fleet
  ownership and its epochs.
- One shared file with run claims. SQLite has no row lock, so every claim
  takes the file lock.
- One file per queue or per worker. A run would span files, and WAL has no
  atomic commit across files.
- A leader with forwarding between processes. The inbox on the control
  database gives the same order with less code.
- `ATTACH` of many files. A commit across attached files is not atomic in
  WAL mode.
- A fence in a `TEMP` trigger. It checks at statement time and covers only
  the tables that it names.
- `key_for` over 16384 slots. It hashes onto every slot, not onto the slot
  set.
- Slot numbers `0..n` with no spacing. An ownership range would then hold
  an uneven share of the slots.
- Foreign writers in a slot file. Each one would need its own fence.

## Consequences

- New tables in slot files: `harvest_shard_identity`, the outbox twin,
  `harvest_inbox_applied`, `harvest_start_idempotency` and the twin of the
  cross-shard children.
- New tables on the control database: `harvest_fleet_layout`,
  `harvest_fleet_inbox`, `harvest_fleet_workers`, `harvest_fleet_tasks`,
  and the build routing and fairness tables.
- Each statement has a Ledger profile.
- The docs of both backends state the takeover limit. The pages are
  `sqlite-backend.md`, `sqlite-plugin.md`, the crate README and the
  upgrade notes.

## Proof

- The commit fence: `crates/autumn-harvest-sqlite/tests/integration/write_fence.rs`
  and the fleet tests in
  `crates/autumn-harvest-plugin/tests/sqlite_plugin_fleet.rs`.
- The writer census: `every_writer_connection_installs_the_fence` in
  `crates/autumn-harvest-sqlite/src/fence.rs`.
- The shared shard rules: `crates/autumn-harvest/src/shard_rules/tests.rs`.
  It checks the start shard choice against the body of the Postgres start
  handler.
- Slot mode, its routes and the layout row:
  `crates/autumn-harvest-plugin/tests/sqlite_plugin_slots.rs`.
- The process election, the control standby and the crash takeover on one
  volume: `crates/autumn-harvest-plugin/tests/sqlite_plugin_processes.rs`.
- The relay and the outbox across slot files:
  `crates/autumn-harvest-plugin/tests/sqlite_plugin_slots/delivery.rs`,
  `crates/autumn-harvest-plugin/tests/sqlite_plugin_slots/children.rs`
  and `crates/autumn-harvest-sqlite/tests/integration/cross_slot_outbox.rs`.
- The inbox of a front and of another host:
  `crates/autumn-harvest-plugin/tests/sqlite_plugin_processes.rs` and
  `crates/autumn-harvest-plugin/tests/sqlite_plugin_fleet_takeover/host_writes.rs`.
- The task market and the remote decisions:
  `crates/autumn-harvest-plugin/tests/sqlite_plugin_slots/queue_market_parity.rs`,
  `crates/autumn-harvest-sqlite/tests/integration/remote_decisions.rs`,
  `crates/autumn-harvest-sqlite/tests/integration/remote_decision_fence.rs`
  and `crates/autumn-harvest-sqlite/tests/integration/remote_tasks.rs`.
- The replica of a Harvest file:
  `crates/autumn-harvest-plugin/tests/sqlite_plugin_fleet_replica.rs`.
- The multi-host takeover of a slot file:
  `crates/autumn-harvest-plugin/tests/sqlite_plugin_fleet_takeover.rs`
  and its modules in `crates/autumn-harvest-plugin/tests/sqlite_plugin_fleet_takeover/`.
