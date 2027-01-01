# HarvestPlugin on SQLite

`HarvestPlugin` runs on two backends. Postgres is the default. The `sqlite`
feature runs the plugin on [`autumn-harvest-sqlite`](sqlite-backend.md)
instead, for an Autumn app built on `autumn-web/sqlite`. This includes a
SQLite fleet app.

Epic [#2466](https://github.com/autumn-foundation/autumn-harvest/issues/2466)
tracks the work. This page describes slice 1,
[#2467](https://github.com/autumn-foundation/autumn-harvest/issues/2467),
[#2472](https://github.com/autumn-foundation/autumn-harvest/issues/2472):
split mode and per-tenant Harvest, and
[#2469](https://github.com/autumn-foundation/autumn-harvest/issues/2469):
API tokens, roles, OIDC and the audit log. The design records are
[`DESIGN-2472.md`](design/DESIGN-2472.md) and
[`DESIGN-2469.md`](design/DESIGN-2469.md).
[#2468](https://github.com/autumn-foundation/autumn-harvest/issues/2468)
ports the read routes, Vantage and declarative queries. Its design record
is [`DESIGN-2468.md`](design/DESIGN-2468.md).
[#2470](https://github.com/autumn-foundation/autumn-harvest/issues/2470)
adds the [transactional outbox](#the-transactional-outbox). Its design
record is [`DESIGN-2470.md`](design/DESIGN-2470.md).
[#2471](https://github.com/autumn-foundation/autumn-harvest/issues/2471)
ports schedules, retention, MCP, webhooks and connectors. Its design record
is [`DESIGN-2471.md`](design/DESIGN-2471.md).

## Turn it on

```toml
[dependencies]
autumn-web = { version = "0.12", features = ["sqlite"] }
autumn-harvest = { version = "0.12", default-features = false }
autumn-harvest-plugin = { version = "0.12", features = ["sqlite"] }
```

The feature is a backend flip, like `autumn-web/sqlite`, which it turns on.
Only an end application may enable it. Cargo unifies features across the
build graph. A library that enables it flips `autumn-web` to SQLite for every
crate in the build.

The app code is the same as on Postgres:

```rust,ignore
autumn_web::app()
    .plugin(
        HarvestPlugin::new()
            .workflows(workflows![offboard_hive])
            .activities(activities![snapshot_hive, purge_hive])
            .state(ArchiveDir("archive".into()))
            .api("/harvest"),
    )
    .run()
    .await;
```

## Where the data lives

Harvest has its own SQLite file. It sits next to the app database:

| `database.url` | Harvest file |
| --- | --- |
| `sqlite://apiary-control.db` | `apiary-control.harvest.db` |
| `sqlite:///srv/app.db` | `/srv/app.harvest.db` |
| `file:/srv/app.db?mode=rwc` | `/srv/app.harvest.db` |

In a fleet app, `database.url` is the control database, so Harvest sits beside
it. No fleet file gets Harvest tables. With
[`sqlite_per_tenant()`](#per-tenant-harvest-in-a-fleet), each tenant also gets
its own Harvest file.

Set the file explicitly with `harvest.sqlite.path` or
`AUTUMN_HARVEST_SQLITE__PATH`, or in code with
`HarvestPlugin::sqlite_path(path)`. The operator setting wins over the code
value. An in-memory app database has no file to sit next to, so it needs one
of them. Each app in one process, as in a test binary, needs its own file.

```toml
[harvest.sqlite]
path = "/var/lib/app/harvest.db"
# How long a failed drive pass waits before it tries again. The tenant wake
# sweep runs on the same interval. An idle driver wakes at its next deadline.
tick_ms = 250
```

Why a separate file: `SqliteRuntime` holds an exclusive writer lock on its
file (issue #1834). The lock would block the app's own pool on a shared file.
A separate file also lets a backup of the app database leave the workflow
history out, and the reverse.

The plugin registers no migration set on a SQLite app. The Postgres sets would
fail on SQLite. `autumn-harvest-sqlite` applies its own schema when it opens
its file. The one Harvest table in the app database is the
[outbox](#the-transactional-outbox). The startup hook creates it.

## Split and external mode

A SQLite app can keep Harvest in a Postgres database. Set the mode and the
Harvest database URL, as on Postgres:

```toml
[harvest]
mode = "split"            # or "external"

[harvest.database]
url = "postgres://harvest:secret@db.internal:5432/harvest"
```

The plugin then takes its Postgres path. That path serves the whole
Postgres management API, Vantage and every builder option. The SQLite
slice limits on this page do not apply. App code uses the Postgres client,
not `HarvestSqlite`.

- **Its own pool.** The plugin builds a Postgres pool from
  `harvest.database.url`. Each connection follows the DSN's `sslmode`, as
  in [`pg_tls`](../crates/autumn-harvest/src/pg_tls.rs). Those rules are stricter
  than in `autumn-web` and libpq: `sslmode=require` checks the certificate
  chain and the host name, and `sslrootcert` is not read. Point
  `SSL_CERT_FILE` at a private CA. The boot opens one connection and logs
  an error that names this remedy when it fails.
- **Migrations.** The `dev` profile applies the Harvest migrations to that
  database. Elsewhere, run `harvest migrate run` against it.
- **The app pool stays SQLite.** No Postgres migration set goes to the app
  database. The transactional outbox relay does not run, and activities get
  no `AppDbPool`. An activity reads the SQLite app pool through
  `ctx.state::<AppState>()`. The SQLite outbox runs in embedded mode only
  ([#2470](https://github.com/autumn-foundation/autumn-harvest/issues/2470)).
- **Loud conflicts.** `harvest.sqlite.path`, `sqlite_per_tenant()` and
  `sqlite_slots` have no effect in this mode, so the build refuses them.
  `HarvestPlugin::sqlite_path` is a default for embedded mode. It only logs
  a warning.

## Per-tenant Harvest in a fleet

`sqlite_per_tenant()` runs one Harvest for each open database of the app's
SQLite fleet (autumn ADR 0019). A fleet in `slot` mode works the same way,
with one Harvest per slot database. The fleet database is the isolation
unit: in `slot` mode, every tenant that routes to one slot shares its
Harvest, as it shares the slot's app data.

```rust,ignore
HarvestPlugin::new()
    .workflows(workflows![process_order])
    .activities(activities![charge_card])
    .sqlite_per_tenant()
    .api("/harvest")
```

| Tenant database | Its Harvest file |
| --- | --- |
| `{root}/{bucket}/acme.db` | `{root}/{bucket}/acme.harvest.db` |
| `{root}/{bucket}/slot-00042.db` | `{root}/{bucket}/slot-00042.harvest.db` |

A tenant id and a slot number hold no `.`, so the fleet never lists a
Harvest file as a database.

```mermaid
sequenceDiagram
    participant F as DatabaseFleet
    participant L as Harvest lifecycle
    participant D as tenant driver
    F->>L: on_open(acme)
    L->>D: open acme.harvest.db, start, register as a worker
    F->>D: close: stop the worker, wait for it
    F->>L: on_close(acme): drop the handle
    F->>L: on_delete(acme): remove acme.harvest.db
```

- **The fleet decides.** The plugin installs a `FleetLifecycle`. An open
  starts the tenant's driver. A close stops it, after the command or pass in
  flight. The plugin never keeps a tenant open by itself.
- **The control Harvest stays.** It runs beside the tenant Harvests, for
  platform workflows such as a tenant purge. `HarvestSqlite` is the control
  Harvest.
- **The same registry.** Every tenant runs the workflows and activities that
  the plugin registers.
- **The tenant key.** `HarvestTenant::current()` gives the fleet database
  key (a tenant or a slot) inside an activity that a tenant driver runs. It is `None` on the control
  driver, and on a task that an activity spawns.
- **Each tenant file names its shard.** A tenant file stamps its routing
  slot and its key name at its first open. It mints each exec id on that
  slot. A file with the stamp of another key fails its open.
- **A delete erases.** A fleet delete removes the tenant's Harvest file and
  its `-wal`, `-shm` and `-journal` sidecars. The `.lock` file stays.
- **No fleet, no boot.** The boot fails when the app has no
  `[database.fleet]`.
- **Shutdown.** The plugin's shutdown hook releases the shared registry, so
  a stopped app frees its state. Tenants that open after it get no driver.

App code reaches a tenant through `HarvestFleet`, an `AppState` extension
and an axum extractor:

```rust,ignore
use autumn_harvest_plugin::sqlite::{HarvestFleet, StartOptions};

#[post("/{tenant}/orders")]
async fn create(fleet: HarvestFleet, Path(tenant): Path<String>) -> AutumnResult<String> {
    let harvest = fleet.open_for(&tenant).await.map_err(to_http)?;
    let run = harvest
        .start("process_order", json!({}), StartOptions::new())
        .await
        .map_err(to_http)?;
    Ok(run.exec_id.to_string())
}
```

`open_for` takes the app's routing key. `open` takes a `FleetDbKey`. Both
open a closed tenant. Both follow the fleet's `create_on_demand`, so they
create a tenant only when the fleet does. The handle holds a lease, so the tenant stays open
while any clone of it lives. The fleet owns the tenant driver:
`shutdown()` on a tenant handle is an error.

`.api(path)` also serves every core route on one tenant, under
`{path}/tenants/{key}/..`. `{key}` is the routing key. For example,
`POST /harvest/tenants/acme/workflows/process_order/start`. These routes
never create a tenant, whatever `create_on_demand` says. A tenant that does
not exist is `404`. A route opens its tenant as background work: it never
goes past `max_open` and never evicts a tenant that the app uses. A full
fleet is `503`. The fleet rules the rest: a bad key is `400` and a tenant
in a delete is `410`. Without `sqlite_per_tenant()` they answer `404`.

The auth layer and the #1802 mutation gate cover these routes too. The gate
passes a read, and a read opens its tenant, which starts its driver. Put the
API behind `api_with_auth` outside `dev`.

### The fleet key and the run tenant

The fleet key picks a Harvest file. The run tenant is a verified claim on
one run (issue #1977), as on Postgres. A start by a tenant-bound caller
stamps the tenant, and each later call checks it on the row.

- **A tenant run lives in the file of its tenant.** A tenant-bound caller
  is bound to the file of its tenant on every route. On a control route,
  such as `POST /harvest/workflows/{name}/start`, the API serves the fleet
  file of the verified tenant. A run with no tenant stays in the control
  file.
- **A tenant route must name the verified tenant.** The path key of
  `/tenants/{key}/..` fills the tenant header. So a caller bound to `acme`
  gets `403` on `/tenants/globex/..`, with an audit row.
- **The row check stays.** In a `slot` fleet many tenants share one file.
  A run of another tenant in the same file is `404`, the same as an unknown
  id. An agent id and a workflow id are unique for each file, not for each
  tenant.
- **No tenant file, no run.** The binding never creates a tenant. A
  tenant-bound call for a tenant with no file is `404`.

### Waking a closed tenant

The fleet closes an idle tenant, and a closed tenant runs no driver. So each
tenant driver records when its Harvest file next has due work. A sweep opens
the tenant at that time.

```mermaid
sequenceDiagram
    participant D as tenant driver
    participant B as wake book (memory)
    participant S as wake sweep
    participant C as control database
    participant F as DatabaseFleet
    D->>B: next_wake_at: when work starts, when idle, when it stops
    loop each harvest.sqlite.tick_ms
        S->>C: write the book
        S->>C: read the due rows of the owned slot ranges
        S->>F: closed: open in the background
        S->>D: run until idle
        S->>F: close it again
    end
```

- **What is due.** `SqliteRuntime::next_wake_at()` gives the earliest of
  these times: an unfired timer, a schedule slot, an activity retry, a run
  backoff and a run deadline. A paused schedule and a disabled scheduler
  give no slot. `None` means no deadline.
- **Where it is kept.** The control database holds one row per tenant in
  `harvest_tenant_wakes (tenant_key, routing_slot, next_wake_at, epoch)`. The boot
  creates the table. `TENANT_WAKES_SCHEMA_SQL` holds its DDL.
- **How late.** A due item fires within one tick, plus the time to open
  the tenant. The sweep runs on `harvest.sqlite.tick_ms`.
- **One host.** A host reads and wakes only the tenants of the slot ranges
  that it owns, and writes only their rows. A slot of a closed tenant runs
  once, not once per host.
- **No eviction.** A wake is a background open. It never goes past
  `max_open`, and a full fleet tries again on the next tick. The fleet
  closes the tenant when no request used it meanwhile.
- **A crash.** A driver records now when work starts. A crash during work
  then leaves a due row, and the next owner finishes the work. A crash
  loses at most one tick of other records.
- **A stuck deadline.** A deadline that a drive cannot clear, such as a
  timer of a run that fails on each drive, comes back once a minute. It
  never hides a healthy deadline of the same tenant.
- **A failed wake.** A tenant that cannot open or start, or whose file is
  not on this host yet, is tried again a minute later. Only a fleet delete
  removes a row.
- **A long run.** A wake keeps its lease for at most five minutes while the
  driver works. It then asks the fleet to close the tenant. A tenant that a
  request uses stays open until the fleet closes it as idle.

### Limits

- With ownership, the payload store deletes no blob: no orphan sweep and
  no purge release. Other hosts keep some tenant files, so a blob can
  have a reference that this host cannot read. See
  [Payload store](#payload-store).
- With `restore_missing` replication, the payload store deletes no blob
  either. A tenant can exist only in its replica until its next open, so
  this disk does not show every reference.
- A closed tenant runs no timer, retry or activity until the wake sweep
  opens it. An app with no control database runs no sweep: the next open
  resumes the runs, and the boot logs a warning.
- A tenant gets its first wake row when its driver starts. A tenant that
  has not opened since this release waits for its next open.
- A takeover loses the runs that the old owner did not ship: at most one
  sync interval of work.
- A direct `DatabaseFleet::restore` to a point in time restores the
  Harvest file at its latest state. Use `HarvestFleet::restore` for one
  target on both files.
- An open of a tenant refuses in the short time between the publish of
  its `HarvestFleet::restore` and the return. Open it again.
- Do not run a direct restore of a tenant while a `HarvestFleet::restore`
  of it runs. A direct restore that publishes just before the
  `HarvestFleet::restore` returns can take its target.
- On Unix the database identity is the device, the inode and the birth
  time. A new file can reuse the inode of a removed file, and the birth
  time tells them apart (issue #2721). A file system with no birth time
  gives the device and inode only. Two direct restores before the next
  open can then keep the old Harvest file, when the new file reuses the
  inode of the recorded file. Elsewhere the identity is
  the creation time, which Windows can keep across a rename. A direct
  `DatabaseFleet::restore` on Windows can then keep the old Harvest file,
  or the target of an earlier `HarvestFleet::restore`. Use
  `HarvestFleet::restore` there: a finished restore binds its target to
  the restored file, so the next open applies it.
- An import or a re-create gives the tenant a new database file. A Harvest
  file with no replica then goes aside, as `<file>.aside-<n>`. Its sidecars
  go with it. When a file cannot move, each moved sidecar moves back and
  the open refuses. The error names the file. On Windows another process
  can hold a sidecar open. The next open tries again. When a move back
  also fails, the error names the sidecar that stays aside. Move it back
  before the next open (issue #2759).
- Sidecars of a missing Harvest file go aside, as `<file>.aside-<n>-wal`.
  So no open starts a new file beside an old WAL.
- `DatabaseFleet::release_ownership` does not wait for a Harvest backlog.
  The shutdown hook ships it within the fleet's final flush, and logs each
  tenant that stays behind.

### Replication

When the fleet replicates (autumn ADR 0019 §5), each tenant Harvest file
ships with its tenant database. It uses the same engine, destination and
ownership epoch, under the tenant prefix:

| Object | Prefix |
| --- | --- |
| The tenant database | `{root}/fleet/tenant/{id}/` |
| Its Harvest file | `{root}/fleet/tenant/{id}/harvest/` |

The plugin builds the destination from `[replication]`. App code that
builds the fleet replication gives the same destination and settings to
`HarvestPlugin::sqlite_tenant_replica(TenantReplica::new(destination,
settings))`.

```mermaid
sequenceDiagram
    participant F as DatabaseFleet
    participant L as Harvest lifecycle
    participant R as replica
    F->>L: on_open(acme, epoch)
    L->>R: restore a missing or stale acme.harvest.db
    L->>L: open the file, record the epoch, start the driver
    loop each sync interval
        L->>R: ship, if this host holds the epoch
    end
    F->>L: on_close(acme): ship until caught up
```

- **A takeover keeps the runs up to the last ship.** A host that opens a
  tenant restores a missing Harvest file before the driver starts, under
  the fleet's `restore_missing`.
- **The Harvest file follows its database.** The file records the identity
  of its tenant database file. A restore gives a new database file. The
  next open then restores the Harvest file from the replica.
- **A stale file never opens.** The file records the newest epoch that it
  opened under. When the replica holds a newer epoch of another owner, the
  open replaces the local file first.
- **A host that lost the range ships nothing.** Each tick checks the
  ownership epoch. A close also reads the epochs at the destination. A
  restore takes the newest epoch first, so a later file of an old owner
  never wins.
- **A host that lost the range commits nothing.** Each tenant file opens
  behind a write fence. A commit hook checks the ownership epoch inside
  each `COMMIT`. A refused commit rolls back and answers `421`. The driver
  stops, and the plugin closes the tenant. The open records the epoch with
  or without a replica, and refuses a file that records a newer one. See
  [the write fence](sqlite-backend.md#the-write-fence-of-a-fleet-file).
- **A takeover loses up to `rpo_secs` of acknowledged writes by default.**
  The new owner restores the last shipped generation. Postgres loses none.
  With ownership on and no tenant replica, the boot logs a warning. To lose
  no acknowledged write, turn on `ship_before_ack`. See
  [Ship before the answer](#ship-before-the-answer).
- **A delete covers both files.** The tombstone marker sits under the
  tenant prefix, and the purge removes both replicas. A re-created tenant
  gets no deleted run back.
- **A restore covers both files.** `HarvestFleet::restore(key, target)`
  restores the database. It keeps the target on disk, and the next open
  restores the Harvest file to the same point. When the Harvest replica no
  longer reaches the target, each open refuses until a new restore. An
  open that does not refuse then removes the target. When it cannot, the
  open refuses, and the error names the target file. A retry applies the
  same target again, so the retry loses no run.
- **A later restore supersedes the target.** The target names the
  database file that its restore published. A direct
  `DatabaseFleet::restore` before the next open replaces that file, so the
  Harvest file goes to its latest state. A direct restore that fails keeps
  the target. `formal/verus/src/restore_target.rs` proves the rule.
- **One checkpointer.** A shipped file opens with
  `wal_autocheckpoint = 0`. The replicator checkpoints only what it has
  shipped.

`HarvestFleet::tick_replicas()` ships once, for tests. It blocks, so call
it on a blocking thread. `HarvestPlugin::sqlite_tenant_replica` needs
`sqlite_per_tenant()`.

## Slot mode

`sqlite_slots(n)` spreads the runs of one app over `n` Harvest files. Each
file is one shard, as a Postgres shard is. The files belong to a named
fleet, `harvest`, that the plugin builds beside the control file. The app
needs no `[database.fleet]` of its own.

```rust,ignore
HarvestPlugin::new()
    .workflows(workflows![process_order])
    .activities(activities![charge_card])
    .sqlite_slots(16)
    .api("/harvest")
```

```toml
[harvest.sqlite.slots]
shard_count = 16                       # a power of two from 1 to 16384
root = "/var/lib/app/harvest-slots"    # default: beside the control file
max_open = 64                          # the most slot files open at one time
idle_close_secs = 300                  # 0 keeps a slot file open
```

The section wins over the code. Without `root`, `app.harvest.db` gives the
directory `app.harvest-slots`.

- **The slot set is evenly spaced.** A shard count `n` gives the slots
  `k * 16384 / n`. A `ShardId` equals its slot. A doubling keeps every
  old slot, so a deployment can widen its count.
- **A wider count moves the hash of some keys.** A key can then hash to a
  new slot while its live run stays in an old one. A plain start checks
  the reuse policy in the hashed slot file only. So it can start a second
  live run of that key. Postgres has the same gap when a shard becomes
  writable. Widen the count when no live run needs a fresh start by its
  key, or start such a key with signal-with-start or update-with-start,
  which find the live run in any slot file. Issue #3153 tracks the fix.
- **A start picks its slot as Postgres does.**
  `POST {api}/workflows/{name}/start` hashes the workflow name and the
  workflow id with the Postgres shard rules. The slot file opens, and the
  fleet creates it on its first start. A start with no workflow id takes a
  random slot, and the slot file mints a workflow id that hashes to it. A
  start of a workflow that the plugin does not register gets its refusal
  from the control file, so it creates no slot file. A debounced or a
  batched start goes to the slot of its key, as on Postgres. So the hold
  and the run it releases share one file.
- **Each start surface picks its slot the same way.** Signal-with-start
  and update-with-start attach to the live run of the key on any file.
  With no live run, they start on the slot of the start route. A batch
  start checks each item on the control file first, then starts each item
  on its slot, in ascending slot order. An atomic batch is atomic in each
  file only, as on Postgres, where each shard commits apart. A DAG trigger
  and a DAG patch go to the home slot of the DAG, `pick_for_dag`. That file
  holds the runs and the schedule row of the DAG. The MCP tools, the
  webhooks, the connectors and the outbox relay use the rules of the
  matching route.
- **Each exec id names its file.** A slot file stamps its slot once, and
  mints each exec id on it. An id with no shard names the control file. A
  route under `{api}/workflows/{exec_id}/..` reads that one file, with no
  scan. An id on a slot outside the set is `404`.
- **Each external task token names its file.** A workflow mints the token
  of an external activity on the shard of its run, as Postgres does. A
  token route, `{api}/activities/external/{token}/complete`, `/fail` or
  `/heartbeat`, reads the slot that the token names first, then the
  control file. A token of an older build names no slot, so the route
  then reads each other slot file, as Postgres reads each shard. A front
  forwards the settle to the driver of the file of the token. When a
  file cannot be read and no other file holds the token, the route
  answers `503`, never a false `404`.
- **A by-id lookup reads the hash slot first.** A live run there answers.
  Otherwise the lookup reads each slot file and the control file. A live
  run wins, and the newest run answers next. When it finds no live run and
  a slot file could not be read, it answers `503`, never a false `404`.
- **A read never creates a slot file.** A route opens a slot as
  background work. It never goes past `max_open` and never evicts a slot
  that a request uses.
- **A fan-out read reads every file.** See
  [Shard ids in slot mode](#shard-ids-in-slot-mode). It opens one slot
  file at a time. The files that it opened stay open until the idle close.
  When an open finds no room, the fan-out closes the oldest file that it
  opened, or another file that only background work used. So a deployment
  with more slot files than `max_open` reads in full. A fan-out admin
  write does the same. A batch operation reaches every file. A search
  filter of the run list reads every file too. The DAG run list reads
  the home slot and the control file. A runtime schedule stays on the
  control file, as a Postgres runtime schedule stays on the default
  shard. A route of one schedule, `{api}/admin/schedules/{id}/..`,
  reads the file that holds the id. App code that calls `HarvestSqlite`
  runs in the control file too.
  `HarvestFleet` opens a slot file by its `FleetDbKey`.
- **No tenant routes.** `{api}/tenants/{key}/..` answers `404` in slot
  mode. The run tenant of a verified caller is still stamped on each run,
  and the row check stays.
- **A closed slot wakes.** A slot file with a due timer, retry or schedule
  slot writes a wake row on the control database, as a tenant file does.
  See [Waking a closed tenant](#waking-a-closed-tenant).
- **Several processes can share one slot fleet root.** The `flock` of each
  Harvest file elects its driver. A second process boots as a standby of
  the control file, and takes it over when the first process exits. A
  request for a slot file that a sibling drives goes through a front
  handle: its reads use a reader of the file, and its writes go to the
  sibling. A crash hands each slot file to the survivor on its next wake
  sweep. A commit on the control database wakes the inbox drain, the relay
  and each waiting front of every process. See
  [Two processes on one volume](sqlite-backend.md#two-processes-on-one-volume-issue-2948)
  and
  [The wake-up across processes](sqlite-backend.md#the-wake-up-across-processes-issue-2948).
- **Each driving process serves its own queues.** The driver of a file
  claims inline the activity tasks of `WorkerConfig::queues` and each
  session task. It decides only the runs of those queues. Each other
  activity task and decision goes through the task market of the control
  database to a process that serves its queue. `[harvest.worker] queues`
  and the role pin narrow the declared queues, as on Postgres. An
  undeclared queue stops the boot. A remote attempt keeps the gates of an
  inline one. The serving process checks its labels, its cost hold and
  its circuit breakers. The task carries its frozen retry policy, so a
  failure that the policy lists never counts toward a trip of a breaker.
  Its claim reads past each row that these gates
  refuse, so a held row never hides a later row that fits. The file of the task admits each start against
  its pauses, its compat pairs, its rate limit and its concurrency key. A
  task of a key holds a slot only from its admission, as a Postgres row
  holds one only from its claim. A full key gives the claim back with no
  crash strike, and the task waits in its file until a slot frees. The
  publish puts at most the cap of a key in the market for each queue,
  activity, `requires` and run build. Busy processes add no task of a key.
  A publication of another such shape blocks no publish after ten
  seconds. So a task that no process can take never blocks a task of its
  key that another process can run. An
  admission that loses its row to an unclaim holds no slot either. The
  next sync takes it back in the file, with its rate token. The serving
  process reads the total deadline again after its admission wait. A
  claim that reads its admission past that deadline runs no body, and its
  task times out with `ScheduleToClose`. The body sees the LLM
  budget of its run, writes its ledger rows and runs in the scope of its
  slot. See
  [The task market](sqlite-backend.md#the-task-market-issue-2948).
- **A process with `harvest.worker_enabled = false` is a front.** It drives
  no file and runs no task. It reads each file with a reader of its own,
  and it sends a start, a signal, a signal by workflow id, a cancel, a
  terminate or an update to the driver process through the inbox. A front start keeps each start
  option, the queue included. A write with no answer in ten seconds
  answers `503` with `Retry-After`.
- **A control file write stays on its volume.** Each volume has its own
  control file, and each host drains the shared control database. So the
  inbox rows of a control file carry the key of its volume. The first
  process of a volume writes that key to `<control file>.inbox-key`, and
  each later process of the volume reads it. A host then applies only the
  rows of its own control file. A driver also applies the rows that a
  process of an older build posts with the shared key `control`. A front
  of a new build needs a driver of a new build, so upgrade the driver
  process of a volume first.
- **A front forwards these writes too.** Each one runs on the driver
  process through the same code as a request there. The answer, the
  effect on the run and the audit row match those of the driver process:
  - `POST /workflows/{workflow_name}/signal-with-start`, and the
    signal-with-start of a webhook and of a connector. A new run keeps
    the start source and the reference of its trigger.
  - `POST /workflows/{workflow_name}/update-with-start`. The result of
    the update handler comes back through the inbox.
  - `POST /workflows/{id}/agent-compensation`, and `agent::send` and
    `agent::delete` when the agent has no run yet.
  - `POST /workflows/{id}/completion-deliveries/{delivery_id}/redrive`.
  - `POST /admin/completion-triggers`.
  - `POST /workflows/{id}/pause` and `/resume`, and their workflow-id
    forms.
  - `POST /workflows/{id}/legal-hold` and `/legal-hold/release`.
  - `POST /admin/queues/{queue_name}/pause` and `/resume`, and
    `POST /activities/{activity_name}/pause` and `/resume`. The hold
    reaches each file, as on the driver process.
  - `POST` and `DELETE /admin/queues/{queue_name}/fairness/{fairness_key}`.
  - `POST /admin/build-routing/policies`, `POST /admin/build-routing/ramp`,
    `DELETE /admin/build-routing/ramp/{queue_name}`,
    `POST /admin/build-routing/compat` and
    `DELETE /admin/build-routing/compat/{build_id}/{compat_with}`. Each
    write reaches each file, as on the driver process.
  - `POST /workflows/{id}/activities/{activity_exec_id}/retry-now` and
    `/fail-now`.
  - `POST /activities/external/{token}/complete`, `/fail` and
    `/heartbeat`.
  - `POST` and `DELETE /admin/start-throttle/{workflow_name}/override`.
  - `POST /admin/rate-limits/{key}`, and `POST` and
    `DELETE /admin/rate-limits/{activity_name}/override`.
  - `POST /admin/circuits/{activity_name}/force-open` and `/force-close`.
  - `POST /admin/gates` and `DELETE /admin/gates/{id}`.
  - `POST /calendars`, `PUT /calendars/{name}` and
    `DELETE /calendars/{name}`.
  - `PATCH /admin/workflow-types/{workflow_name}/run-defaults` and
    `PATCH /admin/activity-types/{activity_name}/defaults`. The driver of
    each file moves the rows of that file.
  - `POST /workflows/batch_reset` and `POST /batch-operations`.
  - `POST /workflows/batch_start`, in one file, in a tenant file and in
    slot mode. In slot mode the checks of the whole batch run on the
    driver of the control file, and each slot group runs on the driver of
    its slot file.
  - `POST /workflows/{id}/reset` and its dry run, which seals an overdue
    run. `POST /workflows/{id}/fork` and `POST /workflows/{id}/rerun`.
  - `PATCH /dags/{dag_name}`, `POST /dags/{dag_name}/trigger`, the MCP
    `start_{dag}` tool, and `POST /dags/{dag_name}/runs/{run_exec_id}/retry`
    with its dry run.
  - `PATCH /workflows/{id}/triage` and
    `POST /workflows/{id}/erase-payloads`. In slot mode the erasure of
    each trigger target and each child in another slot file runs on the
    driver of that file.
  - `POST /admin/schedules/workflow`, `PATCH /admin/schedules/{id}`,
    `/pause`, `/resume`, `DELETE /admin/schedules/{id}`, `/trigger` and
    `/backfill`.
  - `POST /admin/retention/run-now`. The driver queues the pass.
- **A front answers each write as the driver process does.** A refusal
  keeps the status and the JSON body that the driver process answers,
  schema violations and quota fields included. A refusal that the driver
  renders keeps its problem code, its problem type and its field errors.
  So a quota refusal of a fork or a rerun has the same body on each
  process. The audit row keeps the summary of the driver. A front needs a control database. A single file with no `database.url` gets a control file beside the Harvest file. See
  [Front processes](sqlite-backend.md#front-processes-issue-2948).
- **A front reads what the driver process stores.** These routes read the
  file through the reader of the front, so they answer as on the driver
  process:
  - `GET /admin/completion-triggers`, `GET /admin/gates` and
    `GET /admin/queues/paused`.
  - `GET /activities`, `GET /activities/{activity_name}`,
    `GET /admin/external-handoffs` and its detail.
  - `GET /batch-operations`, `GET /batch-operations/{id}` and the dry run
    of `POST /batch-operations`.
  - `POST /workflows/{id}/replay-diagnosis` and
    `POST /admin/workflows/replay-canary`. A front replays with the history
    policy and the query timeout that each runtime opens with.
  - `GET /workflows/{id}/archived-history`. A front keeps the archiver of
    the app, so it reads the same archive.
- **A front reads the liveness of a file from the worker registry.** The
  driver of a file is the worker whose heartbeat names the file. Its row
  must be healthy and not `Stopped`, and under a slot owner its slot lease
  must be live at the epoch of the file. The `/workers` routes resolve a
  driver the same way. A Postgres API replica reads the worker table so.
  - `GET /workflows/{id}/diagnose` takes the liveness, the worker id and
    the labels of that driver. The breakers live in the memory of the
    driver, so a front reads no breaker phase, as a Postgres replica with
    no worker. For the same run, a front and the driver process answer the
    same report while no breaker is open.
  - `GET /admin/preflight` passes `writer_lock` and `shard_availability`
    when a healthy row drives the file, and names its worker. With no
    such row, both fail.
  - `worker_coverage` reads the queues of each healthy row that is not
    `Stopped`: the driver of the file and each sibling that serves the
    task market. A queue that no such row names is uncovered, and the
    check fails. A Postgres preflight reads the worker rows so. A driver
    with no task market and no queue list serves each queue, so its row
    names the queue of each activity too. The driver process and a front
    answer the same check, in each layout.
- **A front forwards each query to the driver process.** A query replays
  the run with the workflow code and the state of a runtime, which only
  the driver holds. So `GET` and `POST /workflows/{id}/query/{query_name}`,
  the two workflow-id query routes, `GET /workflows/{id}/queries` and the
  agent state read go through the inbox, as a write does. The answer and
  each refusal are those of the driver process. The driver records no
  applied row for a query, and the front removes its inbox row once it
  reads the answer. A driver of an older build does not know the query
  op, so the front answers `503` with `Retry-After` at its deadline. A
  driver of this build or later refuses an op that it does not know at
  once.
- **A front answers for what lives in the memory of the driver.**
  `GET /admin/retention` answers no shard. With retention on, it adds
  `placed_elsewhere: true`, as a Postgres process with no janitor does.
  `POST /admin/retention/run-now` goes to the driver process, which queues
  the pass. With retention off, each process answers `503` with the
  summary `no local retention runtime owner` and a failed audit row, as
  on Postgres. `GET /admin/circuits` and
  `GET /admin/circuits/{activity_name}` read the breakers of the driver
  through the inbox, so a front answers the phases of the driver.

### Signal, cancel and await between slot files

A run can signal, cancel or await a run in another slot file, or in the
control file. The caller records the request, and the outbox of its file
keeps it, as a Postgres caller defers a request to a run on another shard.
After each pass, a driver hands the pending requests of its file to the
relay of the process. The relay delivers each one through the driver of the
target file, then records the outcome in the caller file. A request by
workflow id reads every file and picks the live run of the key, as the
Postgres fan-out does.

A target file that a sibling process or another host drives gets the op
through `harvest_fleet_inbox` on the control database. The owner of the slot
applies it once, and the relay reads the outcome. A fan-out by workflow id
reads a file that a sibling process drives through a reader of this
process. A standby process relays the requests of its slot files too: it
reads the control file through a reader, and sends an op for it through the
inbox. A miss inside the grace window is not final, so a run that
appears late still gets the op. Each drain resumes after
the last row of the drain before, so pending awaits of live runs never hide
a later row. DONE rows stay for
`rpo_secs + lease_secs`, so the first open after a takeover re-applies the
ops that a restored file lacks. A single-file deployment prunes them, and
their applied rows, in the drain loop of its control file. A takeover after that window can lose an
apply. An erasure of a run tombstones each payload copy of it in the inbox
and in the applied set of its file. These are the input of a front start,
the payload of a signal, the input and the output of an update, the args
and the answer of a front query, and the output of an await. A refused
signal-with-start or update-with-start names the newest run of its key. A
refused settle of an external token names the run of the token. So
an erasure of that run finds the row of a refused write too. Each row stays, so a second post still changes nothing.
A DONE write that comes after the erasure tombstones its row too, and so
does a late record in the applied set. A single-file deployment with a
control database erases the copies in its inbox in the same way.
[The inbox of the control database](sqlite-backend.md#the-inbox-of-the-control-database)
has the rules.

A signal that the payload codec cannot encode stays pending, as on
Postgres. The target file reports the failure, and the relay delivers the
request on a later pass. A terminal target reports `target_terminal` first,
so the relay never encodes a signal for it. A by-id target in another file
keeps a codec failure pending too. No run moves between files, so the
Postgres `MIGRATED` and `MIGRATING` states have no twin here.

A request to a run that no file holds fails `target_unknown` after
`unknown_target_grace_window`, five seconds by default. A fan-out by
workflow id cannot read a slot of another host, so a request that needs it
stays pending. A cancel
by workflow id reports `ExternalCancelDelivered` only after a complete
read of the files. [Requests between files](sqlite-backend.md#requests-between-files)
has the rules.

### Children in another slot file

A `Distributed`, `Shard` or `ResidencyKey` child resolves through the
router of its parent file, as on a Postgres worker. A child of another
slot gets one row of `harvest_cross_shard_children` in the parent file, and
the parent transaction writes nothing else. After each pass, a driver hands
the due rows to the relay of the process. The relay creates the child in
the file of its slot, through the driver of that file or through
`harvest_fleet_inbox`. The owner of a slot with no file creates the file.
The relay then pulls the terminal back, and moves a race-loser cancel and a
parent-close cascade over the boundary. It reads the terminal event of the
child, not its last row. So a child whose close cascades to a detached
grandchild still gives its parent its output, its typed failure or its
cancel reason. A slot that no host serves keeps
the row pending, and the child never falls back to the parent file. See
[Children in another slot file](sqlite-backend.md#children-in-another-slot-file).

### Schedules in slot mode

Each slot file holds the code schedules that the Postgres shard rules give
its slot:

| Schedule | Slot file |
| --- | --- |
| A workflow schedule | the default slot, `S[0]` |
| A DAG schedule | the home slot of the DAG, `pick_for_dag` |
| An `all_writable_shards` DAG schedule | every slot |

- **A slot file registers its schedules when it opens.** The boot opens each
  slot file that a code schedule targets, on the slots of this host. A
  closed slot file wakes for its next fire, as for a due timer.
- **Each fire is a run of its slot file.** Its exec id names the slot, as
  each slot run does.
- **The ids of a slot file name the slot.** On `S[0]` a schedule id is
  `schedule_id(name)`, as on a single file. On each other slot it is
  `schedule_id_on(name, Some(slot))`, and the workflow id of a fire is
  `sched:{name}@{slot}:{secs}`. So each row has its own id, and a route of
  one schedule reads every file to find it. The jitter of each fire still
  seeds from `schedule_id(name)`.
- **A widening moves a DAG schedule only onto a new slot.** The home slot
  hashes the DAG name over the slot set, as on Postgres. When the old home
  opens next, it deletes its stale row, as the Postgres scheduler collects
  a stale DAG row.
- **Each slot file runs the canary probes.** `GET {api}/admin/canary`
  reads each slot file. See [Synthetic liveness canary](#synthetic-liveness-canary).
- **The build refuses `all_writable_shards` on a workflow schedule.** Only a
  DAG schedule takes it, as on Postgres.
- **The list routes read every file.** `GET {api}/admin/schedules`, the
  herd forecast `GET {api}/admin/schedules/herd` and the fleet decision log
  `GET {api}/admin/schedules/decisions` read each slot file and the control
  file, as Postgres reads each shard. A slot that this process cannot read
  makes the schedule list and the herd forecast `partial`. The decision log
  reads a slot of another host through its owner, by the inbox. A file that
  still fails, such as a file that cannot open or a host that is down,
  fails the decision log with `503`, as an unreachable shard does on
  Postgres. Each decision names the shard of its file. The control file holds shard `0xFFFF`,
  which the `i16` field shows as `-1`.

**The first boot in slot mode moves each code schedule off the control
file.** One transaction on the control file keeps the pause and the
override of the old row in a handoff row, and deletes the old row. Each
boot reads the handoff rows before any slot file opens. A standby process
waits until the control file holds no row to move before its slot files
open, also when it sees the lock of the owner first. Each slot file that
the schedule targets registers it. Then one transaction applies the pause
and the override, and records the take. So a crash loses no operator state,
and a restart does not restore an old pause over a later change. A crash
can delay a fire, but the move never fires one slot twice. The next fire
comes from the slot file. The run counters, the last fire and an
exhausted run limit start again on the slot file. Old fires stay in the
control file, and their history and decisions stay there.
[Code schedules in slot mode](upgrading/sqlite-slot-schedules.md) gives the
steps.

### Shard ids in slot mode

Each file is one shard, and each row names the shard of its file:

| File | Shard id |
| --- | --- |
| A single Harvest file | `0` |
| A tenant file | `0` |
| A slot file | the shard of its slot |
| The control file of slot mode | `65535` (`0xFFFF`), the shard of `UNENCODED` ids |

- **A fan-out read reads every file.** The run list, the count, the
  summaries, the schedule and DAG lists, the admission views, the paused
  queues, the activity list, the handoff list, the history exports, the
  version gate reports, the reachability report, the usage report, the
  codec rotation report and the schedule overrides read each slot file and
  the control file. Each row names its shard.
- **A slot with no file holds no row.** A read never creates a slot file,
  so the read counts that slot as read.
- **A fleet read reaches a slot of another host through its owner.** The
  read sends a read-only op through the inbox, and the owner of the slot
  answers it. So each host reads every file, as Postgres reads every
  shard. These reads do so: the build routing read, the compat read and
  the retire check, `GET {api}/workflows/summaries`,
  `GET {api}/workflows/count`, `GET {api}/admin/queues/scaling`, the
  admission views (`/admin/debounce`, `/batches/pending`,
  `/admin/start-throttle`, `/admin/concurrency` and `/admin/quotas`),
  `GET {api}/admin/queues/paused`, `GET {api}/dead-letters`, the fleet
  decision log and the ramp guard. The run list, the Vantage pages, the
  stalled and bloat lists, the dead-letter aggregate, the schedule and DAG
  lists, the herd forecast, the schedule overrides, the usage and codec
  rotation reports, the version gate reports, the hold and handoff lists,
  the queue coverage and fairness reports, the shard health report and the
  status summary do so too.
- **A by-id schedule route reaches a slot of another host.** The run
  history, the decision log and the forecast of one schedule forward
  their read to the owner of its slot. So each answers `200` on each host.
- **A slot that this process cannot open is unavailable.** A file that
  cannot open, or a host that does not answer, is one. A soft read then
  answers `partial` and names the slot in `unavailable_shards`, never an
  empty list. A hard read, such as the summaries and the held starts,
  fails the request with `503`, as on Postgres.
- **The replay canary replays a run of another host on its owner.** The
  canary reads the candidates of each file first, with no history. The
  owner of each file then replays the sampled runs of that file and
  answers the reports only. So no history crosses the inbox, and the
  sample covers every slot, as on Postgres.
- **The history exports load a run of another host through its owner.**
  The owner reads the candidates of its file and loads one history per
  answer. A history over 16 MiB of JSON fails its own run with a reason
  that names its size, so one answer on the control database stays
  bounded. The default `max_bytes` of an export is 10 MiB, so a usual
  export never meets that bound. A host that does not answer fails the
  rest of its runs at once, so an export waits one deadline per host.
- **An erasure reaches a read answer in the inbox.** A front removes the
  row of a read once it holds the answer. A row can stay when the front
  times out. A read answer can hold payloads of many runs, so an erasure
  of any run tombstones each read answer that the inbox still holds.
- **A fan-out write reaches a slot of another host through the inbox.**
  This covers each admin write over the slot files: a hold, a calendar
  write, a pacing write and its clear, a build routing write, a
  completion trigger, a fairness weight, a type-defaults job, a
  dead-letter call and a retention run-now. The owner of the slot applies
  the write. A write that opens no missing file answers there as for a
  file with nothing to change. So each route answers as it does on one
  host. An owner that does not answer in ten seconds makes the slot a
  failed shard. Each later slot of that owner host in the same call then
  fails at once, with no forward. The first forward of a call also pings
  each other owner host of the call, all at once. A host that does not
  answer its ping in ten seconds fails its slots at once. So any number of
  hosts that are down cost one wait of ten seconds together, not one for
  each host or each slot. A retry sends each forward again.
- **A lineage read reaches every file at each level.** The children read
  and the tree read of a slot run read each slot file and the control
  file. A slot of another host answers through its owner. One owner watch
  spans all the levels of one read. So a host that is down costs one wait
  of ten seconds for the whole walk. On a standby process a sibling
  drives the control file. The read reaches that file through the driver
  of the sibling, so the answer stays `complete`.
  A child that the relay has not started yet shows as `PendingStart`. The
  filter `?status=PendingStart` selects these rows only, as on Postgres.
- **A slot-mode run list pages over every file.** Its cursor holds the
  position of each file, `shard:rowid,shard:rowid`. A single file keeps its
  rowid cursor.
- **A queue or activity hold reaches every file.** It creates a missing
  slot file, so a run that lands there later sees the hold. A queue hold
  with a `shard_id` reaches that file only. A write that misses a file
  answers `207` with `status: "partial"` and `partial_failures`, as on
  Postgres.
- **The dead-letter routes span every file.** The list and the
  aggregate merge the rows of each file. A bulk call, a redrive and a
  single replay act on the file that holds each row. See
  [Dead-letter routes](#dead-letter-routes).
- **A type-defaults change reaches every file.** The SLA recompute and
  the cap rewrite move the rows of each slot file and of the control file,
  as Postgres moves the rows of every shard. A slot with no file holds no
  row, so the job opens no missing slot file. A file that does not open,
  or a batch that fails, is in `unavailable_shards`. A front sends each
  batch through the inbox to the driver of its file, and so does a host
  for a slot of another host. With ownership on, the run-default and
  activity overrides live on the control database, which every host
  shares, as they live on the one default shard of Postgres. So each
  batch checks the same override on each host, and a run that starts on
  any host takes the same defaults. The first host that boots copies the
  overrides of its control file there. Without ownership, the control
  file holds them.
- **A rate-limit baseline and each pacing override reach every file.** The
  baseline, the activity rate-limit override and the start throttle
  override write the bucket of each slot file and of the control file, as
  Postgres writes every shard. A baseline and a set create a missing slot
  file, so a task or a start that lands there later reads the change. A
  clear opens no missing slot file, which holds no override. A slot of
  another host gets the clear through the inbox, and a missing file there
  holds no override either. A baseline
  that misses a file answers `503`. An override that misses a file answers
  `207` with `shard_errors`, or `503` when no file takes it. The audit row
  is then `failed`. A baseline set before this change is in the control
  file only. A baseline has no TTL, so each slot file keeps the declared
  limit. Post it again to copy it to each slot file. An older override
  stays in the control file only until its TTL ends.
- **Each calendar write reaches every file.** A slot schedule reads the
  calendars of its own file. So a create, a date replace and a delete
  write each slot file and the control file, as Postgres writes every
  shard. A create opens a missing slot file. A replace reads each file
  first, and a file without the calendar is a `404` that changes no file.
  The owner of a slot of another host answers that read and each write.
  A file that fails a write is a `503`, and a retry converges. A calendar
  made before this change is in the control file only. Create it again to
  copy it to each slot file, then replace its dates.
- **A retention run-now queues a pass on every file.** The Postgres pass
  reads every shard. So `POST /admin/retention/run-now` queues a pass on
  each slot file and on the control file. A slot with no file holds no
  run, so the call opens no missing file. A slot of another host gets the
  call through the inbox, and its owner queues the pass. So the call
  answers `200` on each host of a fleet with several hosts.
- **A completion trigger reaches every file.** A run fires the triggers
  of its own file, as a Postgres run fires those of its shard. So an
  unscoped create writes each slot file, in ascending slot order, then the
  control file, as Postgres writes every shard. A slot of another host
  gets the write through the inbox. A file that fails stops the create.
  Each file that took the row then gets its old row back, and the route
  answers with the error of that file. A failed restore names each file
  that keeps the new row, as on Postgres. Each slot file copies the route
  triggers of the control file at its open. So a slot file that opens
  after a create, or that a create missed, fires the trigger too. The
  list reads the control file, so it shows each trigger once. No route
  deletes a trigger, on either backend.
- **The admission gates live on the control database.** Postgres keeps
  its gates in one store on the default shard, and a start on each shard
  reads that store. So a gate write goes to the control database only, and
  the list shows each gate once. Each start producer of a slot file reads
  those gates in its start transaction. A slot file matches a `shard_id`
  gate with its slot. A control database that does not answer fails
  closed, as on Postgres. See [Admission gates](#admission-gates).
- **Batch operations reach every file.** A batch reset, a batch job and
  a dry run go to the control file and to each slot file, through the
  owner of each slot. A batch job has one id in every file, and its view
  sums the rows of each file. A new job enrolls each slot, also a slot
  with no file yet, so a run that comes later never joins it. A file that
  fails makes the reset `partial`, with `unavailable_shards`. A job that
  misses a file answers `503`. A retry with the same `idempotency_key` and
  the same submission sends it again. A retry with another submission
  names the stored job and changes no file, as on Postgres. A status
  filter of the job list applies to the merged status of each job.
- **The preflight reads each slot file.** `GET {api}/admin/preflight`
  runs its file checks on the control file and on each slot file of this
  host. A check names each slot file that fails it. A slot of another host
  is a `warn` in `shard_availability`, because the preflight of its owner
  checks it. A slot with no file holds no row, so it has no check.
- **One process keeps one set of circuit breakers.** A Postgres worker
  process keeps one breaker registry for all of its shards. In slot mode
  the control file and each slot file of one process share one registry.
  So a force, and each automatic trip, holds the activity in each file
  that the process drives. A slot file that opens later shares it too. A
  file that cannot share it does not open, so no file misses a force
  silently. A force from a front goes to the driver of the control file. A sibling
  process that drives other slot files keeps its own breakers, as a second
  Postgres worker process does. A force is in memory only, so a slot file
  that moves to that sibling does not take it.

#### Shard health

`GET /admin/shards/health` reports each file as one shard, with the
Postgres shape and the Postgres gates. A single file is shard `0`, with the
roles `readable`, `writable` and `default`. In slot mode the router gives
the roles of a slot. The control file is `readable` and `writable`. A slot
that this process cannot open is `unavailable` with `shard_unreachable`.

- **Schema.** `applied_count` counts the Harvest tables of the file. The
  missing tables are in `missing_migrations`. SQLite has no migration list.
- **Queue depth.** It counts the claimable tasks of the file: `PENDING`,
  due, inside the close deadline, not held, in a run that is not paused.
  SQLite has no capability filter, so `constraint_demands` stays empty.
- **Worker coverage.** It reads the worker registry on the control file. A
  row covers a shard when it drives the file now, or when its process may
  drive the file: each process without slot owners, or a process with the
  owner of the slot. A covering row counts as a cover of each required
  queue. With `[harvest.worker] queues`, the task market serves a queue,
  so this view can overstate the cover of a narrowed row.
- **Scheduler.** The driver of a file fires its schedules, unless its
  process runs with `harvest.scheduler_enabled = false`. Each registry row
  records that switch in its `scheduler` column. So the scheduler of a
  shard runs while a live, active row with the switch on covers it. Its
  last tick is the latest heartbeat of those rows. A shard with an active
  schedule and no such row reports `scheduler_not_running`, as a Postgres
  process with the scheduler off does. A row of an older build reads as on.

#### Status summary

`GET /admin/status` answers the Postgres body with the Postgres verdicts.
The shared builder of `status_summary` merges the reads and applies the
thresholds of `HarvestPlugin::with_status_thresholds`.

- **Shards.** The block reads the report of `GET /admin/shards/health`.
- **Dead letters, queues and stalled runs.** Each file gives its dead
  letters, the age of its newest dead letter, its claimable tasks by queue
  and its stalled runs. The claimable count is the one of the shard health
  report. The stalled count is the one of the stalled list, and it stops
  at the critical threshold plus one, as on Postgres.
- **Workers.** The block reads the worker registry on the control file.
  A failed read of the registry makes the control shard unavailable.
- **An unavailable file.** A file that no owner can read, such as a slot
  of a host that is down, is in `unavailable_shards`. Each block except
  `shards` is then at least `degraded` with `shard_unreachable`.

The workers block lists outliers, as on Postgres. Each process keeps a
window of the outcomes of the tasks that it ran. Its heartbeat writes the
window to its registry row, in `task_stats`, with a cohort key. The key
names the queues, the build, the labels, the handlers, the slots and the
codec keys of the process, with the active key. A codec key change starts
a new cohort. The window then keeps only the tasks dispatched after the
change, as on Postgres. The block compares the healthy `Active` rows of
one cohort, so a process of another shape is no peer. A task counts only
on the process that ran its body. A driver that records a remote task for
a serving process does not count it. A successful result that the
finalize refuses, such as one past its result cap, counts as a failure, as
on Postgres. A serving process applies the same result cap, with the
offload size that the publish carries. Each heartbeat also sets the
`harvest_worker_outlier` gauge of the process, as on Postgres: it compares
the process with the live rows of its cohort. A draining process, or a
failed read of the registry, sets each dimension to `0`.

### Ownership

When `[database.fleet.ownership]` is set, the slot fleet joins the slot
ownership of the app. It has the owner, the ranges and the epoch of the app
fleet. So a host drives only the slot files of its own ranges. A start for
a slot of another host goes to its owner through the control inbox. Each
slot file opens behind the write fence of
[the fleet file](sqlite-backend.md#the-write-fence-of-a-fleet-file).

`sqlite_tenant_replica` ships each slot Harvest file too, under the epoch
of its slot. Its root gets the suffix `fleets/harvest`. Without it, the
plugin uses the `[replication]` settings of the app. With
`[database.fleet] restore_missing`, a host that takes over a range restores
each slot file at its first open. The wake sweep opens an owned slot with
due work, so its runs go on with no request. By default a takeover loses
up to `rpo_secs` of acknowledged writes. Postgres loses none.

#### Ship before the answer

`ship_before_ack = true` in `[harvest.sqlite]`, or
`AUTUMN_HARVEST_SQLITE__SHIP_BEFORE_ACK=true`, makes each write of a slot
file or a tenant file wait until the replica holds it. Then the write
answers. A takeover restores each write that answered, as Postgres keeps
each committed write. `TenantReplica::ship_before_ack(true)` turns it on in
code. It is off by default:

- Each write waits for one ship. So it costs one round trip to the replica
  destination.
- A write that does not reach the replica answers `503` with
  `Retry-After`. The write is in the local file, so a retry with the same
  idempotency key finds it.
- A host that lost the range ships nothing, so its write answers `503`.

Without a replica, the boot logs a warning and refuses nothing. A host that
takes over a range then starts from its own copy of each slot file, or from
none.

A broker connector, a webhook, an MCP tool or an HTTP start on a slot of
another host goes through the control inbox, and the owner applies it. A
redelivery of the message, or a retry with the same idempotency key, starts
no second run. A signal-with-start or an update-with-start for a slot of
another host answers `503`.

By default the control Harvest file does not move with a slot. Each host
drives the control file of its own volume. The opt-in
[shared control file](#shared-control-file) changes that. The admission
gates of a fleet live on the control database, which every host shares, as
Postgres keeps
them on the default shard. A gate that one host creates binds the slot
files of every host, and each host lists the same gates with the same ids.
A host that is down reads the gates at its boot. A create or a lift that
the control database refuses answers `503`, and no host applies it. A
retry then applies it once. A host that cannot read the control database
fails closed, as each producer does on Postgres. See
[Admission gates](sqlite-backend.md#admission-gates).

#### Shared control file

`shared_control = true` in `[harvest.sqlite]`, or
`AUTUMN_HARVEST_SQLITE__SHARED_CONTROL=true`, makes the hosts share one
control Harvest file. `TenantReplica::share_control(true)` turns it on in
code. It is off by default. It needs slot mode, `[database.fleet.ownership]`
and a replica of the slot files: an enabled `[replication]` section or
`HarvestPlugin::sqlite_tenant_replica`. Without one of them, the boot stops
and names the missing part. A front (`harvest.worker_enabled = false`)
cannot share the control file yet, so its boot stops too.

- The host that holds the control slot drives the control file. The
  control slot is the default slot, the first slot of the set.
- The control file ships to the replica under `control/harvest` in the
  replica root of the slot fleet, under the epoch of the control slot.
  With `ship_before_ack`, a control file write answers only after the
  replica holds it, as a slot file write does.
- The API tokens, the write audit and the sampling policies live on the
  shared control database, not in the control file. So a token works on
  every host and after a takeover. Tokens and audit rows in the control
  file of an older boot do not move: mint the tokens again.
- A host that takes the control slot restores the control file before it
  drives it. It restores when its own copy is missing, or when its copy
  is from an older epoch than the replica holds. Then the runs of the
  control file go on there. A takeover loses up to `rpo_secs` of control
  file writes.
- The control file opens behind the write fence of the control slot. A
  host that lost the slot commits nothing more to it.
- A host that loses the control slot lets the control file go. It stops
  the driver of the file and each loop that works through it, such as the
  outbox relay and the audit export. It ships nothing more. Its control
  routes then go to the host of the control slot, as below. It drives the
  file again when it gets the slot back.
  Its connector consumers do not start again until the process restarts.
- A host that does not hold the control slot drives no control file.
- Only the host of the control slot runs the outbox relay. An outbox start
  to a slot of another host goes through the inbox, and the owner of the
  slot applies it.

A host that does not hold the control slot has a front handle of the
control file:

- A write to the control file, such as a signal of one of its runs, goes
  through the inbox with the key `control`. The driver of the control
  file applies it, and the client gets its answer.
- A read that fans out over the files, such as the run list, reads the
  control file through its driver.
- Each other read of the control file, such as the describe of one run,
  reads a follower copy beside the control file
  (`<control file>.follower`). At each tick, the host restores that copy
  from the replica when the replica changed. So such a read can lag the
  driver by the ship interval (`rpo_secs`) plus one tick. A read after a
  write of the same client can miss that write. Send a read that must see
  the newest state to the host of the control slot. Until the replica
  holds the control file, such a read answers `503`. The host never reads
  its own control file, because that file is not the file that the driver
  writes.

The `HarvestSqlite` extractor gives only the control Harvest of a driver.
On a host without the control slot it answers `503`. The code schedules of a control file
from before slot mode keep no pause state when this setting is on.

##### Turn on the shared control file in a fleet that runs

Before this setting, each host drives the control file of its own volume.
After it, only the host of the control slot drives a control file. The
runs in the control file of each other host do not move to the shared
file.

1. Find the host that holds the control slot. Its `slots` claim the routing
   slot of the default slot.
2. On each other host, let the runs of its control file end, or cancel
   them. A host whose `slots` do not claim the control slot never drives a
   control file again. Its boot stops while its control file holds a run
   that is not terminal. The error names the file and some of the runs.
3. Turn the setting on at the host of the control slot first. It keeps its
   control file, and it ships the file to the replica.
4. Turn the setting on at each other host.

A host that claims the control slot, but does not hold it at its boot,
passes the check. When it takes the slot later, it restores the control
file from the replica if its own copy is from an older epoch. That restore
replaces its own copy and the runs in it. So let the runs of that host end
too, before you turn the setting on there.

To turn the setting off, restart each host without it. Each host then drives the control
file of its own volume again. The host of the control slot keeps the
shared runs. The other hosts start from their own older copies. A host that drives its
control file with the setting off writes runs that no replica holds. To
turn the setting on again, let those runs end first: the boot check counts
them.


file for a live run of that key, as Postgres reads every other shard. A slot
file of another host cannot be read. So with ownership on, such a request
answers `409` and names the slots that it could not check. Leave out
`workflow_id`, and the fork derives a key that no other run holds.

A continue-as-new into another type keeps its `workflow_id`, so the key of
the target type can route to another slot. The successor still lands in the
file of its predecessor. So before the successor starts, the driver looks
for a run of the target key in the other files, as a Postgres worker reads
each shard:

- A run in a slot file whose key routes to another slot reads its own file,
  then the control file and each other slot file.
- A run in a slot file whose key routes to its own slot reads its own file
  and the control file.
- A run in the control file, such as a schedule fire or a start of app
  code, reads its own file and each slot file.

A run in any state except `CONTINUED_AS_NEW` or `TERMINATED` holds the key.
Such a run fails the continuing run with the Postgres reason. When the
reason names the shard `unencoded`, that shard is the control file. A slot
with no file holds no run.

A slot file of another host cannot be read. So with ownership on, each
cross-type continuation whose key routes to a slot of another host fails
closed, every time. A retry on the same host fails again. Keep such an
entity on one type, or put the slots of the deployment on one host. The
probe opens each file read only. A slot file that no driver has open then
keeps an empty `-wal` and `-shm` file after the read, until its next writer
closes it.

### The layout row

The first boot in slot mode or tenant mode writes the table
`harvest_fleet_layout` on the control database. It holds the mode and the
shard count. A later boot compares its own layout with the row, before any
Harvest file opens:

| Change | Result |
| --- | --- |
| The same mode and count | the boot runs |
| A larger shard count | the boot runs, and the row records the new count |
| A smaller shard count | the boot fails: the files of the dropped slots would strand their runs |
| Another mode, or no mode after a fleet mode | the boot fails |

Slot mode needs a control database, for the layout row and the wake rows.
The boot fails without one. The build refuses `sqlite_slots` together with
`sqlite_per_tenant()`, because both modes write slot keys to one wake
table.

## How it runs

```mermaid
flowchart LR
    H[HTTP handlers] -->|commands| C[(mpsc)]
    A[App code: HarvestSqlite] -->|commands| C
    C --> D[driver task<br/>owns SqliteRuntime]
    D -->|poll_once at each deadline and after each command| F[(app.harvest.db)]
    H -->|list, describe, history| R[SqliteReader<br/>read-only]
    A -->|list, describe, history| R
    R --> F
```

- **One writer.** One task on the app's Tokio runtime owns the
  `SqliteRuntime`. Writes reach it over a channel and run one at a time. An
  activity runs on the app's runtime, so a task that it spawns, such as a
  fleet open, lives there too. A long activity delays the next write.
- **A deadline instead of `LISTEN`/`NOTIFY`.** The driver drives every run
  after each batch of at most 32 commands. The batch bound keeps a steady
  stream of requests from starving the runs. After an idle pass, the driver
  waits for the next command or the next deadline
  ([ADR 0021](adr/0021-sqlite-driver-deadline-wait.md)).
  `SqliteRuntime::next_wake_after` gives that deadline: an unfired timer, a
  schedule slot, a retry backoff, a run backoff or a run deadline. So a due
  item fires at its time, and an idle driver runs no pass between two
  deadlines.
- **Progress goes to an in-process hub.** Each driver installs a
  `ProgressSink` on its runtime. The hub sends the live chunks of a run on
  a broadcast channel of `PROGRESS_HUB_CAPACITY` chunks. A full channel
  drops its oldest chunk, and a slow reader gets `ProgressRecv::Lagged`.
  So a publish never blocks the driver. A durable chunk wakes the
  durable readers after its commit, and wakes that wait merge.
  `HarvestSqlite::subscribe_progress` and `subscribe_durable` read the hub.
  The [progress streams](#progress-streams) read it too.
- **Streams are in-process only.** A Postgres `NOTIFY` reaches each
  listener of the database. The hub reaches the readers in the driver's
  process only. Another process sees no chunk and no wake. A chunk with no reader drops, as a `NOTIFY` with no
  listener does. A channel goes when its last reader goes. The driver
  closes every channel when it stops. The
  [change stream](#workflow-change-stream) of a fleet also polls the files
  of another process.
- **The wait has a ceiling.** Each wait ends after 5 seconds, or after the
  tick when the tick is longer. The sleep runs on the monotonic clock, so a
  jump of the wall clock delays a deadline by at most the ceiling. The next
  retention pass also ends the wait.
- **A failed pass waits one tick.** A broken run fails each pass. Its pass
  waits `harvest.sqlite.tick_ms`, so the run retries at that rate and cannot
  spin the task. No update hook and no `PRAGMA data_version` watch is
  needed: the writer lock refuses a second writer, and each write of this
  process is a command.
- **Reads do not wait.** List, describe and history use a read-only
  `SqliteReader`, so a long activity never blocks them.
- **A query replays off the driver.** The driver reads the rows. The replay
  runs on the caller's task.
- **Shutdown.** The plugin's shutdown hook stops the driver and releases the
  writer lock. `HarvestSqlite::shutdown()` does the same from app code, for
  example in a test, where `TestApp` runs no shutdown hook.
- **Restart resumes.** A task that a crash left `RUNNING` is reclaimed when the
  file opens, so its activity runs again. Activities are at least once, as on
  Postgres.
- **Worker sessions.** The process is one worker. It draws one worker id at
  boot, and each open of each file uses it. A restart draws a new id, so it
  breaks each open session, as a lost Postgres worker does.
  `WorkerConfig::max_concurrent_sessions` caps the sessions of each file,
  and its default turns them off. See
  [the backend guide](sqlite-backend.md#9c-worker-sessions).
- **Worker labels.** `WorkerConfig::labels` are the labels of each file. An
  activity with `requires` runs only when they meet it. See
  [the backend guide](sqlite-backend.md#activity-dispatch-options).
- **Cost hold.** `cost_deferrable_activities` and
  `WorkerConfig::with_cost_hold` hold their activity types while the cost
  signal is high, as on Postgres. Each driver shares the one hold, so one
  signal holds every file. A held task stays `PENDING`. The driver wakes at
  `cost_hold_recheck` to read the signal again. A local activity in the
  hold fails the build. See [Cost-aware deferral](cost-deferral.md).
- **Workflow task timeout.** `WorkerConfig::workflow_task_timeout` and
  `poison_pill_threshold` reach each runtime of the process, the decider
  of the task market included. A decision past the budget is cut off, and
  the threshold cut fails the run, as on Postgres. See
  [the backend guide](sqlite-backend.md#workflow-task-timeout-issue-494).
- **Eager activity start.** `WorkerConfig::with_eager_activity_start`
  reaches each file. A cycle starts its first activity in its own
  transaction. It is on by default, as on Postgres. See
  [the backend guide](sqlite-backend.md#the-eager-activity-start).
- **Pause ceiling.** `WorkerConfig::max_workflow_pause_duration` is the
  longest pause of a run in each file. A longer pause resumes itself, as on
  Postgres. `HarvestSqlite::pause_workflow` and `resume_workflow` pause and
  resume a run from app code. See
  [the backend guide](sqlite-backend.md#pause-and-resume-a-run-issue-2938).
- **Run ceilings.** The plugin passes the `max_workflow_execution_timeout`,
  `max_workflow_chain_timeout` and `max_workflow_attempts` of its builder
  to each file, as the Postgres plugin passes them to its worker.
  `HarvestPlugin` has no setter for them on either backend, so all three
  stay unset. The build refuses a
  workflow duration past the Postgres range, as `try_build` does. A run
  ends `TIMED_OUT` at its chain deadline, as on Postgres.

## App state in activities

`ctx.state::<T>()` reads the same map in a workflow, an activity, a local
activity and a query replay:

- every value given to `HarvestPlugin::state(..)`;
- `AppState`, which the plugin adds at startup, as the Postgres worker does.

`AppState` carries what exists only after boot, such as the app pool and the
fleet:

```rust,ignore
#[activity]
async fn purge_hive(ctx: &ActivityContext, hive: String) -> Result<(), String> {
    let state = ctx.state::<AppState>().ok_or("no app state")?;
    let fleet = state.shards().and_then(|s| s.fleet()).ok_or("no fleet")?;
    // ...
}
```

## From app code

The plugin installs a `HarvestSqlite` handle at startup. Take it as an
extractor, or read it from the app state:

```rust,ignore
use autumn_harvest_plugin::sqlite::{HarvestSqlite, StartOptions};

#[post("/hives/{name}/offboard")]
async fn offboard(harvest: HarvestSqlite, Path(name): Path<String>) -> AutumnResult<String> {
    let started = harvest
        .start("offboard_hive", json!({ "hive": name }), StartOptions::new().workflow_id(&name))
        .await
        .map_err(|e| AutumnError::service_unavailable_msg(e.to_string()))?;
    Ok(started.exec_id.to_string())
}
```

The handle has `start`, `signal_with_start`, `signal`,
`signal_by_workflow_id`, `cancel`, `terminate`, `query`, `update`, `describe`,
`list`, `history` and `shutdown`. The schema checks follow Postgres:

- `start` checks the workflow's `input_schema` first (issue #373).
- `signal_with_start` checks it only when it creates a run. An attach
  discards the input, so it needs none.
- A signal checks the `arg_schema` of a declarative `#[signal]` handler
  (issue #610), after the committed key probe. A retry of a delivered keyed
  signal stays a duplicate, even when the schema changed since.

A violation is `HarvestSqliteError::InvalidInput` or `InvalidSignal`. Over
HTTP it is the Postgres `400` with `violations`.

## The durable agent

`HarvestPlugin::agent(harness)` hosts the durable agent of
`autumn-harvest-agent`. It calls `autumn_harvest_agent::register`, so the
app needs no `SqliteRuntime` of its own. The driver gives the harness to
each agent activity as state:

```rust,ignore
use autumn_harvest_agent::{AgentHarness, AgentId, AgentOp, Approval};
use autumn_harvest_plugin::sqlite::{HarvestSqlite, agent};

let plugin = HarvestPlugin::new()
    .agent(AgentHarness::new(model).agent(profile))
    .api("/harvest");

// In a handler that takes `harvest: HarvestSqlite`:
let id = AgentId::new("support", "acct-42")?;
agent::send(&harvest, &id, &AgentOp::message("hello"), Some("m-1")).await?;
let state = agent::state(&harvest, &id).await?;
agent::decide(&harvest, &id, &signal, &Approval::Approve, Some("d-1")).await?;
```

The module `sqlite::agent` mirrors the durable agent calls of
`autumn_harvest_agent::sqlite`:

- `send` starts the agent when it has no run. A steer or an interrupt goes
  first, to the running run.
- `delete` ends the agent once its inbox is empty.
- `current_run` and `state` read the running run. With no run they return
  `None`.
- `decide` sends a decision to the approval wait that its signal names. The
  approval notice of the harness names the signal. For a one-shot
  `agent_loop` run, call `HarvestSqlite::signal` with its execution id.
- `reload_profiles` sends `Control::ReloadProfile` to each running agent
  of a kind. Each agent then reads the profile of the harness again. Call
  it after a restart with a new harness. An ended agent stays ended.

No call drives the run. The driver runs each op, so a long model turn
delays the next write. An activity runs on the driver task, so make these
calls from app code. A call from an activity body can wait for its own
driver and hang.

An answer check reads the run tenant, as on Postgres. A task tenant alone
admits nothing.

The agent keys its stores by agent id, with no tenant. With
`sqlite_per_tenant()`, each tenant driver shares the one harness. So the
plugin puts the memory, episode, transcript, workspace and response cache
keys of a tenant run in the namespace of its fleet database. Two tenants
with one agent id then keep their own data. A run on the control driver
keeps the keys as they are. A store call off every driver has no tenant,
so the harness refuses it. A `CacheScope::Shared` response cache stays
shared, as its scope asks. In a `slot` fleet, the tenants of one slot
share one namespace, as they share one Harvest file. The overlay,
sampling policy, directory and mesh spend stores hold data of a kind or
of the app, so they keep their keys.

The agent reads its profile overlays through the store of the harness,
such as `SqliteOverlayStore` in a file of its own. In a fleet database that
a replicator checkpoints, open it with `SqliteOverlayStore::with_connector`.
Each call then opens its own connection with the pragmas of the fleet. See
the profile overlay section of `docs/agent-adapter.md`.

Pass the same store to `HarvestPlugin::agent_overlay_store` to serve the
`/agents/{kind}/profile` routes, as on Postgres. The control router serves
them and the `/admin/agents/{kind}/sampling-policy` routes. The sampling
policy lives in the control Harvest file. Each audit row of these routes
goes to that file, so `GET /admin/audit` lists it. No `/tenants/{key}/..`
route serves them, because the stores are global to the app.

## The write ledger

`HarvestPlugin::write_ledger(config)` turns on the opt-in write ledger of
agent writes (epic #2972, phase 5). It is off by default. It works as on
Postgres:

- The driver gives the config to the runtime of the control file and of
  each fleet tenant file. Each file holds its own ledger tables and its
  own digest keys.
- With the switch on, each resolved write of the agent stores one row in
  the transaction that completes its attempt. A run that does not opt in
  writes no ledger row. An attempt that the task market serves for
  another process stages its entries on that process. The driver of the
  file stores them with the completion, as on Postgres. An entry with a
  field that the build of the driver does not know stores no row. The
  completion still applies, so the body does not run again.
- With `WriteLedgerConfig::with_export`, a pump streams the rows at the
  driver tick. The claim and the apply run on the driver, and the delivery
  on a task of its own. The control file streams as
  `harvest_write_ledger`, and each fleet tenant file under its own stream
  id. A tenant id over 36 bytes does not fit a stream id, so that file
  records its ledger and streams nothing. The plugin logs an error.
- Each file draws a random shard once, when it is created. A fleet file
  that you delete and create again under the same tenant id gets a new
  shard, so a receiver never drops its new records as duplicates.
- A fleet tenant file that the plugin wakes for its due work sends its
  ledger backlog before the file closes. A file that closes with a backlog
  records a wake, so the rows stream without a new run.
- `POST /workflows/{id}/erase-payloads` destroys the key of each run that
  it erases. `HarvestSqlite::destroy_write_ledger_key` destroys the key of
  one run on its own. `HarvestFleet::open_for` gives the handle of a
  tenant.

The build does not refuse the write ledger with `sqlite_per_tenant()`. The
agent runs per tenant too (see [The durable agent](#the-durable-agent)), so
each tenant file records the ledger rows of its own agent runs, and of each
activity of your own that calls `ActivityContext::record_write`.

[The write ledger](audit-export.md#the-write-ledger-of-agent-writes-epic-2972)
section of the audit export guide has the fields, the OCSF shape, the
keyed digests, the chain and the erasure rule.

The write ledger is not the audit export. `HarvestPlugin::audit_export`
sets the `audit_export_*` options, the same on both backends. On SQLite the
plugin then runs an exporter at the driver tick. It streams the
`harvest_audit_log` rows of the control file as shard `0`, with the
Postgres batch, signature and chain. A bad webhook, a webhook with no
secret and a short chain key fail the build. The four audit export routes
serve the control Harvest, with the Postgres bodies and audit rows. See
[the audit export guide](audit-export.md).

## The transactional outbox

A start from the handle commits in the Harvest file, not in your business
transaction. To start a run only when your rows commit, write the start to
the outbox on the connection of that transaction (issue #2470):

```rust,ignore
use autumn_harvest_plugin::WorkflowStartRequest;
use autumn_harvest_plugin::sqlite::enqueue_workflow_start_outbox;
use diesel_async::AsyncConnection as _;

conn.transaction(async |conn| {
    insert_order(conn, &order).await?;
    enqueue_workflow_start_outbox(conn, &WorkflowStartRequest {
        workflow_name: "process_order".to_owned(),
        workflow_id: order.id.clone(),
        queue_name: "default".to_owned(),
        input: json!(order),
        memo: None,
        search_attrs: None,
    })
    .await
})
.await?;
```

- **The table.** The startup hook creates `harvest_workflow_outbox` in the
  app's primary database. In a fleet app, that is the control database.
  A fleet tenant database has no outbox table, so a write there fails.
  `OUTBOX_SCHEMA_SQL` holds the DDL, for an app that applies it before the
  deploy. A table of another shape fails the boot.
- **The relay.** It drains the due rows every
  `harvest.outbox.poll_interval_ms`, in batches of `batch_size`. The control
  Harvest runs each start. A failed start keeps `last_error`, and backs off
  with `base_retry_delay_ms` and `max_retry_delay_ms`. `claim_ttl_ms` has no
  effect: one process holds the Harvest file, so one relay runs.
  `harvest.outbox.enabled = false` stops the relay, and the rows wait. Two
  apps with two Harvest files must not share one app database.
- **Exactly once.** A rolled-back write leaves no row. A committed row runs
  once, across a crash before the relay and a crash between the start and
  the mark. The relay starts a row only when its
  `(workflow_name, workflow_id)` has no run, in any state. This is stricter
  than Postgres: a key that an API start already used, or that an operator
  terminated, is marked with that run and does not run again.
- **Flush.** `flush_workflow_start_outbox(&state)` and
  `drain_workflow_start_outbox_once` drain the SQLite outbox, as on
  Postgres. An activity or a workflow cannot call them: they run on the
  driver task, and the start would wait for that task.
- **Refusals.** The writer refuses an empty or blank `workflow_id`, and
  `search_attrs` that is not an object of JSON primitives. The relay starts
  each run on the `queue_name` of its row, as on Postgres. A duplicate key is a no-op. An unknown workflow
  or an input over the cap fails at start, and the relay retries it, as on
  Postgres.
- **Split and external mode.** No SQLite relay runs. The boot warns when
  the app database holds undelivered starts from embedded mode.
- **In-memory app database.** Its pool has one connection. A flush then
  waits while the caller holds that connection. Use a file.

## Completion callbacks

`HarvestPlugin::completion_callbacks(config)` sets the completion-callback
config on both backends. On SQLite each file sends its own deliveries:

- A pump runs at the driver tick for the control file and for each open
  fleet tenant file. It runs only with a config, so an app with no config
  sends no query for the deliveries.
- The claim and the apply run on the driver. The posts run on a task of
  the pump, so a slow or hanging target never holds the single writer.
- The pump uses the Postgres rules: a batch of at most 100 rows, a lease
  of 30 s, a check of each target against the live allowlist, the shared
  retry and Retry-After rule, and a `CALLBACK` dead letter on the
  `completion-callback` queue. Each write is guarded on the attempt of its
  claim, so a late apply changes nothing.
- With no deliverer in the config, the plugin sends with the HTTP
  deliverer, as on Postgres. Each runtime signs with its own secret.
- A fleet tenant file that the plugin wakes sends its due deliveries
  before the file closes. A file that closes with a delivery that waits
  records a wake at the end of its backoff.
- A stop during a post drops the claim. Its rows go again when their lease
  ends, as after a crash of the Postgres scanner.
- Retention keeps a delivery that waits, is claimed or `FAILED`, and its
  `CALLBACK` dead letter, as on Postgres. So `GET /dead-letters` still
  lists a failed callback after its run is purged. A `DELIVERED` delivery
  goes with its run, and each real retention pass deletes the `DELIVERED`
  rows whose run is gone.
- An erasure tombstones the payload of each delivery of the run and the
  input of its `CALLBACK` dead letter, also after a purge. The state and
  the schedule of the delivery stay. The codec rotation sweeps both.

Two admin routes manage the delivery rows of a run. Both routes need no
config, and both keep the Postgres paths, status codes, bodies and audit
rows:

- `GET /workflows/{id}/completion-deliveries` lists the rows of the run
  by callback index. An unknown run is an empty `200`. It adds no audit
  row.
- `POST /workflows/{id}/completion-deliveries/{delivery_id}/redrive`
  resets a `FAILED` row to `PENDING` and deletes its `CALLBACK` dead
  letter. It answers `202`. A row in another state answers `200` with
  `outcome: "not_failed"`. A row of another run is a `404`.
- The redrive raises the attempt cap by its own value and keeps the
  attempt, as on Postgres. The row is due at once.
- Only a redrive writes a `succeeded` audit row. A `404` and a
  `not_failed` answer write a `failed` row with the reason. A delivery id
  that does not parse is a `404` with no audit row.
- A replay or a redrive of a `CALLBACK` dead letter redrives its delivery
  in the same way. See [Dead-letter routes](#dead-letter-routes).

See [Completion callbacks](sqlite-backend.md#completion-callbacks) for the
runtime calls.

## Completion triggers

`HarvestPlugin::completion_triggers` adds triggers in code, on both
backends. Each open syncs them into the Harvest file as static rows, as
the Postgres runner syncs them into each shard at boot. A failed sync
fails the start. The build refuses a trigger with an unknown source or
target, as `try_build` refuses it on Postgres.

```rust,ignore
use autumn_harvest::completion_trigger::CompletionTrigger;

HarvestPlugin::new()
    .workflows(workflows![process_order, send_receipt])
    .completion_triggers(vec![CompletionTrigger::new("process_order", "send_receipt")]);
```

The terminal transaction of a source run starts each target, so the
target commits with its source. See
[Completion triggers](sqlite-backend.md#completion-triggers) for the
terminal paths that fire and the gaps.

`GET /admin/completion-triggers` lists the triggers of the Harvest file,
the oldest first. It has no admin layer, as on Postgres.
`POST /admin/completion-triggers` needs harvest admin. It stores a trigger
with the Postgres checks, in the Postgres order:

- a reserved target type is a `403`;
- an unregistered source or target is a `404`;
- a guard that does not decode is a `400`;
- the id of a code trigger is a `409`. The builder owns that row.

A new or replaced row is a `201` with the stored row. A re-POST replaces
each field, so a missing `condition` clears the guard. Neither route
writes an audit row, as on Postgres. A run fires the triggers of its own
file, so a create writes every file, as Postgres writes every shard. With
a Harvest per tenant, each tenant route reads and writes the file of its
tenant only. An unscoped create writes the control file, then each tenant
file that a process drives now. A front, or a process beside the driver,
sends that write through the inbox to the driver of the file. A tenant
file with no driver runs no run. It copies the route triggers of the
control file at its next open, before its driver runs, so it fires them
too. In slot mode an unscoped create writes each slot file and the control
file. See [Slot mode](#slot-mode). A file that fails stops the create and
restores each file that took the row, as Postgres restores each shard.
The list reads the control file, or the file of a tenant route.

Each host of a slot fleet with several hosts keeps its own control file.
An unscoped create reaches each slot file of each host, so a run on a
slot fires the trigger on any host. With ownership on, the create also
writes the row to the control database, which every host shares. Each
host copies a new row into its own control file at its next tick. So the
list of each host shows the trigger, and a run there with no shard fires
it. A create that the control database refuses restores each file and
fails.

## The management API

`.api(path)` mounts these routes. Each one keeps its Postgres path, status
codes and field names (#2489). A body carries the fields this backend
stores, so it can be a subset of the Postgres body.

| Route | Notes |
| --- | --- |
| `GET /health`, `/health/live`, `/health/ready` | `/health` adds `backend: "sqlite"` and `path`. `/health/ready` reads the file |
| `GET /workflows` | `workflow_name`, `workflow_id`, `workflow_id_prefix`, `state`, `owner`, `severity`, `legal_hold`, `sla_breached`, `nd_blocked`, `limit`, `page_size`, `cursor`, `order`, `started_after`, `started_before`, `exec_id_prefix`, `failure_cause`, `start_source`, `min_history_events`, `history_bloat_min_events`, `search_attr`, `search_attr_filter`, `filter`, `no_progress_minutes`, `include_sleeping`. The keys from `order` to `filter` share the Postgres parse, so a bad value answers the Postgres `400`. `search_attr`, `search_attr_filter` and `filter` keep the Postgres meaning: numbers compare as numbers, a string never matches a number, `!=` needs the key, and `filter` keeps its precedence, its index rule and its limit of 32 predicates. A `filter` that names a canary workflow with `=` or `IN` shows its runs. SQLite refuses with `400` an equality on a number of magnitude 2^63 or more, and a request with more than 64 attribute tests. A number bound keeps every digit against a stored integer. SQLite reads a stored number with a fraction or an exponent as the nearest 64-bit float, and compares it with the nearest float of the bound. An `IN` list has no length limit. `min_history_events` keeps the runs with at least that many events. With `history_bloat_min_events`, the list holds the live runs with at least that many events, the largest history first. Each row then adds `history_event_count`. One shared check refuses `history_bloat_min_events` with `no_progress_minutes`, or with `cursor`, `page_size` or `order`, with the Postgres `400`. `failure_cause` matches the search attribute of that name, on the plain, the stalled and the history size lists, as on Postgres. `start_source=unknown` also matches a run with no source. Each row of each list carries `start_source` with the Postgres null rules: a run with no source reads `unknown`, and `start_source_ref` is only there when it is set. The run describe reads both fields with the same rules. The start route records `api`, and each other start path records the Postgres source that [the backend table](sqlite-backend.md#6-starting-a-workflow) lists: a webhook, a broker connector, the outbox relay and a DAG trigger included. `order=asc` reads the oldest run first, and `order` asks for the `{ workflows, next_cursor }` envelope, as on Postgres. With `no_progress_minutes`, the list holds the open runs with no event for that many minutes, oldest stall first. Each row adds `last_event_at`, `last_event_age_seconds` and `stall_reason`, as on Postgres. In slot mode each key filters each slot file, and the merge keeps the global order. Postgres serves no other key |
| `GET /workflows/registered` | |
| `GET /workflows/{id}` | the run and the first 100 events |
| `GET /workflows/{id}/history` | `after`, `limit`, `event_type` |
| `GET /workflows/{id}/result` | `wait` |
| `POST /workflows/{workflow_name}/start` | `workflow_id`, `input`, `memo`, `search_attrs`, `reuse_policy`, `queue`, `completion_callbacks`, `context_headers`. A value of `completion_callbacks` that does not decode answers `400`, and a target that the allowlist refuses answers `422`, as on Postgres. A start that a debounce, a batch or a throttle holds answers `202` with the Postgres body. A quota refusal answers `429`. A DAG answers `400`. Each call adds the Postgres audit row |
| `POST /workflows/{workflow_name}/signal-with-start` | A DAG answers `400`. Each call adds the Postgres audit row |
| `POST /workflows/{id}/signal/{signal_name}` | `Idempotency-Key` header or `idempotency_key` query. Each call adds one audit row on the run that took the signal. A malformed id or an unknown run adds one failed row |
| `POST /workflows/{id}/cancel`, `/terminate` | optional `reason`. Each call adds one audit row on the run that it stopped. A malformed id or an unknown run adds one failed row |
| `GET`/`POST /workflows/{id}/query/{query_name}` | |
| `POST /workflows/{id}/update/{update_name}` | runs in the request and answers `200` with `update_id` and `output`. An unknown update name answers the Postgres `409` with `update_id` and `error`, but writes no event. Postgres admits the update first, then its replay fails it, so its history keeps both events. The UI update form refuses an unknown name here, and Postgres shows it as admitted |
| `GET /workflows/{id}/update/{update_id}/result` | searches the retry chain, deepest first. `200`, `409`, `202` or `404`, as on Postgres |
| `POST /workflows/{workflow_name}/update-with-start` | starts or attaches, and runs the update in the request. Each call adds the Postgres audit row. See [Update-with-start](#update-with-start) |
| `GET /workflows/{id}/queries` | the sorted names of the query handlers of the run |
| `GET /workflows/types/{workflow_name}/handlers` | the declared query and update handlers. An unknown type lists none |
| `GET /workflows/by-id/{workflow_name}/{workflow_id}` | also `/result` |
| `POST /workflows/by-id/{workflow_name}/{workflow_id}/signal/{signal_name}` | adds the audit row of the execution route. A key with no run adds one failed row on this route |
| `GET`/`POST /workflows/by-id/{workflow_name}/{workflow_id}/query/{query_name}` | wraps the answer as `execution_id` and `result` |
| `POST /workflows/by-id/{workflow_name}/{workflow_id}/cancel` | admin only. Optional `reason`. The row of the cancel names the execution route, as on Postgres |
| `POST /workflows/{id}/agent-answers/approval/{signal_name}`, `.../authorization/{signal_name}` | admin or a role that names the route. Also by-id. See [Agent answers](#agent-answers) |
| `GET /workflows/count` | `group_by`, `workflow_name`, `state`, `started_after`, `started_before`, `limit_groups` (#2468) |
| `GET /workflows/summaries` | admin only. The Postgres filters, order and keyset cursor. Each row names the shard of its file |
| `GET /workflows/registered/{name}/schema`, `/interface` | |
| `GET /workflows/{id}/children` | `status`, `workflow_name`, `limit`, `cursor`, `depth`. Also by-id |
| `GET /workflows/{id}/tree` | `max_depth`, `max_nodes`, `summary` |
| `GET /workflows/{id}/run-chain` | |
| `GET /workflows/{id}/timeline` | |
| `GET /workflows/{id}/logs` | admin only. `limit`, `cursor`, `level`, `since` |
| `GET /workflows/{id}/awaitables` | admin only |
| `GET /workflows/{id}/diagnose` | admin only. See [Stall diagnosis](#stall-diagnosis) |
| `GET /workflows/{id}/stack` | also by-id |
| `GET /workflows/{id}/history/export` | `payload_policy`, `max_bytes` |
| `GET /workflows/{id}/stream` | live progress chunks, not admin-gated. See [Progress streams](#progress-streams) |
| `GET /workflows/{id}/stream/durable` | `after` or `Last-Event-ID`. Stored chunks, not admin-gated. See [Progress streams](#progress-streams) |
| `GET /executions/{exec_id}/events/stream` | admin only. `Last-Event-ID`. See [Execution event stream](#execution-event-stream) |
| `GET /admin/history/exports` | `workflow_name`, `state`, `state_group`, `updated_after`, `updated_before`, `shard_id`, `limit`, `payload_policy`, `max_bytes`. See [Batch history export](#batch-history-export) |
| `GET /admin/history/export-sample` | admin only. `workflow_name`, `states`, `per_workflow`, `order`, `shard_id`, `payload_policy`, `max_bytes`. See [Replay sample export](#replay-sample-export) |
| `GET /ui/workflows`, `/ui/workflows/{id}`, `/ui/schedules`, `/ui/schedules/{id}/runs`, `/ui/schedules/{id}/backfill`, `/ui/dags`, `/ui/dead-letters`, `/ui/workers`, `/ui/admin/gates` | [Vantage](#vantage) |
| `GET`/`POST /admin/tokens`, `DELETE /admin/tokens/{id}` | the Postgres handlers. See [Auth](#auth-tokens-roles-and-audit) |
| `GET /admin/audit` | the Postgres handler and filters |
| `GET`, `PUT`, `DELETE /admin/tls/key-exchange-policy` | admin only. See [TLS key exchange policy](#tls-key-exchange-policy) |
| `GET /openapi.json` | the Postgres document. It needs no admin |
| `GET /admin/config`, `/admin/overrides`, `/admin/preflight` | admin only. See [Admin reads](#admin-reads) |
| `GET /admin/usage` | admin only. `from`, `to`, `group_by` |
| `GET /admin/version-gates/usage` | admin only. `workflow_name`, `change_id`, `recorded_version`, `state_group`, `shard_id` |
| `GET /admin/version-gates/retirement-check` | admin only. `change_id`, `min_safe_version`, `workflow_name`, `state_group`, `shard_id` |
| `GET /admin/workflow-types/reachability` | admin only. `workflow_type` |
| `GET`, `PATCH /admin/workflow-types/{workflow_name}/run-defaults` | admin only. See [Run defaults](#run-defaults) |
| `GET`, `PATCH /admin/activity-types/{activity_name}/defaults` | admin only. See [Activity defaults](#activity-defaults) |
| `POST /workflows/{id}/replay-diagnosis` | admin only. It writes nothing |
| `POST /admin/workflows/replay-canary` | admin only. `sample_size`, `workflow_name`, `queue_name`. `queue_name` matches the stored queue of each run |
| `GET /admin/schedules`, `GET /admin/schedules/{id}` | [Schedules](#schedules-and-retention) (#2471) |
| `POST /admin/schedules/workflow` | upserts, and answers `201` |
| `PATCH`, `DELETE /admin/schedules/{id}` | a `PATCH` of a code schedule sets an override |
| `POST /admin/schedules/{id}/pause`, `/resume` | |
| `POST /admin/schedules/{id}/trigger` | admin only. `?force=true` triggers a paused schedule |
| `GET /admin/retention`, `POST /admin/retention/run-now` | admin only. [Retention](#schedules-and-retention) |
| `POST /workflows/{id}/pause`, `/resume` | admin only. Optional `reason` on a pause. Also by-id. See [Pause routes](#pause-routes) |
| `POST /activities/{activity_name}/pause`, `/resume` | admin only. Optional `reason` and `actor` on a pause |
| `POST /admin/queues/{queue_name}/pause`, `/resume` | admin only. A pause needs a `reason`. `shard_id` takes only `0` |
| `GET /admin/queues/paused` | |
| `GET /activities`, `GET /activities/{activity_name}` | admin only. See [Activity routes](#activity-routes) |
| `POST /workflows/{id}/activities/{activity_exec_id}/retry-now`, `/fail-now` | admin only. Each call adds one audit row |
| `POST /activities/external/{token}/complete`, `/fail`, `/heartbeat` | a complete or a fail adds one audit row |
| `GET /admin/external-handoffs`, `GET /admin/external-handoffs/{token}` | `state`, `workflow_name`, `execution_id`, `activity_name`, `token`, `shard_id`, `due_before`, `updated_before`, `limit` |
| `GET /admin/concurrency`, `/admin/debounce`, `/admin/start-throttle`, `/admin/quotas`, `GET /batches/pending` | admin only. [Admission views](#admission-views) |
| `GET`, `POST`, `DELETE /admin/start-throttle/{workflow_name}/override` | admin only. Each write adds one audit row |
| `GET /admin/gates` | the gates and the producer contract. See [Admission gates](#admission-gates) |
| `POST /admin/gates`, `DELETE /admin/gates/{id}` | admin only. A create or a lift adds one audit row |
| `GET /admin/completion-triggers` | the triggers of the control file, or of the tenant file of a tenant route. See [Completion triggers](#completion-triggers) |
| `POST /admin/completion-triggers` | admin only. Adds no audit row. Writes every file, and a failed file restores each file. The id of a code trigger is a `409` |
| `GET /admin/circuits`, `GET /admin/circuits/{activity_name}` | admin only. See [Circuit and rate-limit routes](#circuit-and-rate-limit-routes) |
| `POST /admin/circuits/{activity_name}/force-open`, `/force-close` | admin only. Each force adds one audit row |
| `GET /admin/rate-limits`, `POST /admin/rate-limits/{key}` | admin only. The list holds the start throttle buckets too |
| `POST`, `DELETE /admin/rate-limits/{activity_name}/override` | admin only. Each write adds one audit row |
| `POST /workflows/{id}/reset` | `?dry_run=true` answers the plan. See [Reset, fork, rerun and batch routes](#reset-fork-rerun-and-batch-routes) |
| `POST /workflows/{id}/fork`, `/rerun` | admin only. An empty rerun body clones the source input |
| `POST /workflows/batch_reset`, `/workflows/batch_start` | admin only |
| `GET /batch-operations`, `GET /batch-operations/{id}` | `status`, `action`, `limit` |
| `POST /batch-operations` | admin only. `dry_run` answers the preview. `idempotency_key` names one job |
| `POST /dags/{dag_name}/runs/{run_exec_id}/retry` | `from_nodes`, `reason`, `operator_id`, `dry_run` |
| `PATCH /dags/{dag_name}` | `paused`, the override fields, `clear_override`, `reason`. Each outcome adds one audit row |
| `PATCH /workflows/{id}/triage` | admin only. `owner`, `severity`, `note`. It appends no event. Each call adds one audit row |
| `POST /workflows/{id}/legal-hold`, `/legal-hold/release` | admin only. `reason`, `hold_until` on a set. Retention keeps a held run |
| `GET /dead-letters`, `GET /dead-letters/aggregate` | admin only. See [Dead-letter routes](#dead-letter-routes) |
| `POST /dead-letters/replay`, `/dead-letters/discard` | admin only. A JSON body or a Vantage form. `dry_run` previews |
| `POST /dead-letters/{id}/replay` | admin only. Each call adds one audit row |
| `POST /dlq/redrive` | admin only. `dry_run` previews. A real redrive adds one audit row |
| `GET /workflows/{id}/completion-deliveries` | admin only. The delivery rows of the run, by callback index. See [Completion callbacks](#completion-callbacks) |
| `POST /workflows/{id}/completion-deliveries/{delivery_id}/redrive` | admin only. Each call with a valid delivery id adds one audit row |

`GET /workflows/{id}/result` follows the Postgres polling contract. A run
that is not terminal answers `204` with `Retry-After: 1`. A terminal run
answers the compact form, with a lower-case `state`. The read follows the
`continue_as_new` chain and the workflow retry chain to the last run. `wait`
polls the file until the run ends or the wait elapses.

`GET /workflows/{id}/history` pages with the Postgres cursor. An event `id`
is its 0-based `event_id` plus one, so `after=0` reads from the first event.
`timestamp` is the append time. An event written before #2489 has a `null`
`timestamp`.

A signal, cancel, terminate, query or update to a `FAILED` run with a live
retry acts on the retry, as on Postgres (#843). A signal names the retry in
`routed_execution_id`.

`tests/support/wire_contract.rs` holds the checks of this contract. The
SQLite suite and the Postgres integration tests run them both.

Each read route of #2468 reads the file through `SqliteReader`, never the
driver. It then calls the same pure step as its Postgres route, so one
function gives the shape on both backends. Each file is one shard, and a
row carries the shard of its file. See
[Shard ids in slot mode](#shard-ids-in-slot-mode).

A declarative `queries![..]` handler answers `GET` and `POST
/workflows/{id}/query/{name}`, as on Postgres. The drive, the query replay
and the awaitables replay all register it.

`HarvestPlugin::workflow_log_persistence` stores the `ctx.log_*` lines in
the Harvest file. `GET /workflows/{id}/logs` reads them. The cap and the
marker follow Postgres. The write is best effort, as on Postgres: a failed
write drops the lines of that cycle and never fails the cycle.

The sections below list more served routes: the admin reads, the
schedules and calendars, erasure, the codec rotation, the metrics and the
agent routes. The plugin serves each route of the Postgres router. The
test `route_parity` in the SQLite plugin suite fails when a route answers
`501`.

### Progress streams

`GET /workflows/{id}/stream` and `GET /workflows/{id}/stream/durable` send
the Postgres frames with the Postgres status codes. Both backends run the
producer loops of `stream_core`. See
[`streaming-progress.md`](streaming-progress.md).

- The stream hub of the file stands in for `LISTEN`. So neither route needs
  a notification URL, and neither answers the Postgres `503` for one.
- `/stream` follows the run on the hub before it reads the run, as Postgres
  opens `LISTEN` first. A terminal run gets one `end` frame.
- `/stream/durable` reads the stored chunks in pages of 256. A live run
  waits for the hub wake or the keepalive tick.
- Each keepalive tick reads the state of the run. A purged run ends the
  stream with `deleted`.
- A stopped driver closes the hub. Each open stream then ends with
  `{"error":"listen_connection_closed"}`, as a dropped `LISTEN` connection
  does on Postgres.
- A stream holds the Harvest of its file. A tenant stream holds the lease
  of the tenant, so the tenant file stays open while the stream lives.
- The hub reaches the readers of its own process only. See
  [How it runs](#how-it-runs). A chunk of a remote activity reaches the hub
  of the driver through the task market, so a reader on the driver gets
  it.

### Execution event stream

`GET /executions/{exec_id}/events/stream` sends the Postgres frames with
the Postgres status codes. Both backends run `run_event_stream` of
`stream_core`. See
[`management-api.md`](management-api.md#sse-execution-event-stream).

- The route is admin-gated, as on Postgres. It writes the
  `execution.stream.open` and `execution.stream.close` audit rows with
  the shard of the file of the run. A decoder adds one
  `payload.decode_read` row at the open.
- A frame `id` is the 0-based `seq` of the event, which is the Postgres
  `event_id`. `Last-Event-ID: n` resumes after the event `n`.
- A `Last-Event-ID` that is not a non-negative `i32` answers `400` with
  `invalid_last_event_id`, as on Postgres. A cursor that names no stored
  event reads from the first event, as on Postgres.
- A backfill over `sse_buffer_depth` answers `409` with `slow_consumer`.
  A full live buffer ends the stream with the `slow_consumer` frame.
- The runtime records a change note for each appended event, each triage
  change and each search attribute upsert. The writes record them in a
  `TEMP` table of the writer connection, so a rolled-back write records
  none. The driver gives the notes to the stream hub after each command,
  each pass and each retention step. They stand in for the `NOTIFY` on the
  events channel of Postgres.
- The route follows the wakes of the run before it reads the run, as
  Postgres opens `LISTEN` first. Each idle tick reads the events again, so
  a write of another process reaches the stream within two keepalives.
- A stopped driver closes the hub, and each open stream then ends with no
  frame, as a failed `LISTEN` reconnect does on Postgres.
- In slot mode, an exec id routes the stream to the file of its slot.
- The shard cutover tests of `authz_integration.rs` have no SQLite twin.
  This backend moves a whole slot file to another host, never one run to
  another file, so no run changes its file during a stream.

### Stall diagnosis

`GET /workflows/{id}/diagnose` answers the Postgres report with the Postgres
status codes. Both backends give the verdict with `finish` of
`diagnose_core`, so one rule ranks the facts.

- The route is admin-gated, as on Postgres. It refuses a query key, as the
  awaitables route does. An unknown run answers `404` with the Postgres text.
- `SqliteReader::diagnose_facts` reads the facts of the run in one read
  transaction. The report writes nothing and never moves a breaker.
- The driver is the one worker of the file. A stopped driver leaves no live
  worker. A driver that runs an activity body still runs, so its rows keep
  their worker. The report then reads no breaker.
- A row has a live worker when the app registers its activity and the
  labels of the driver meet its requirements. A session member needs the
  driver that its session pins. A restart changes the worker id.
- A row that a run scheduled before its activity was registered takes the
  registered requirements. Its first claim freezes them, as on Postgres.
- A run has no workflow task row. A run that a drive has work for reports a
  `PENDING` workflow task, so it is not `no_pending_work`.
- In a slot fleet or a single file, a task or a decision that waits in the task market is
  `PENDING`. Its worker is a live registry row that lists its queue,
  registers its type and has the labels that it requires. With no such row
  the report is `activity_no_worker` or `workflow_no_worker`, with the
  queue of the work. A held task or decision is `RUNNING`. Its claimant is
  the worker that holds the market row. A dead claimant makes the task an
  orphan, as on Postgres. Each registry row records the activity and
  workflow types of its process. A row of an older build counts for each
  type.
- `GET /workflows/{id}/stack` reports the status and the claimant of a
  remote task from its market row too.
- A rate limit wait moves the row to the refill time. A real run then reports
  `activity_deferred` with `rate_limit_exhausted`. A due row on a drained
  bucket reports `activity_rate_limited`, as on Postgres.
- The replay runs the awaitables report under the query timeout. A failed
  replay degrades to `history_only`, as on Postgres.
- The report decodes the error that it shows. A decode adds one
  `payload.decode_read` audit row.
- In slot mode, an exec id routes the report to the file of its slot.

Some Postgres tests have no SQLite twin:

- The build tests have twins in `sqlite_plugin_processes.rs`: a remote
  task or decision pinned to a build that no live process runs has no
  worker, and a compat pair counts as cover. The diagnosis reads the builds
  of the market row, which the publisher keeps current with the compat
  pairs. The tests of one worker and the drain tests have twins.
- Two replica tests have twins there too. The breaker of the driver is no
  block of a remote task while a peer serves its queue. A front, which runs
  no worker, reads no breaker as a block.
- The rolling deploy and off-build rate limit tests have no twin, because
  their risk does not exist here. Each market row keeps the requirement
  that its publisher froze, and the claim checks that value. The file of
  the run admits each remote start with the rate rule of its own driver.
  So the build of the claimant changes neither gate.
- A missing rate bucket is no refusal here, because a claim builds it again.
  The Postgres test of a missing bucket has no twin until that rule is
  decided.
- A driver probes an organic breaker at once, so the tests of a breaker
  that the snapshot already cleared have no HTTP twin. The unit tests of
  `sqlite::diagnose` cover the breaker rule.

### Workflow change stream

`GET /workflows/changes/stream` sends the Postgres frames with the Postgres
status codes. Both backends run `run_change_stream` of `stream_core`. See
[`management-api.md`](management-api.md#workflow-change-stream).

- The route is admin-gated, as on Postgres. It writes no audit row, as on
  Postgres.
- The stream hub of the file stands in for the `LISTEN` connections. So
  the route needs no notification URL, and never answers the Postgres
  `503`.
- The hub counts the change notes of the runtime, as the execution event
  stream reads them. One drain counts one notification for each run that
  it names. Postgres sends one `NOTIFY` for each run that a transaction
  changed.
- A frame comes at most once each second. The changes during that gap
  join into the next frame.
- A stopped driver of the control file closes its hub. Each open stream
  then ends with `{"error":"listener_closed","retry":true}`, as on
  Postgres.
- A tenant route follows the file of its tenant, and holds the lease of
  the tenant while it lives. So does a request of a verified tenant, as
  its list reads that file only. The end of that file ends the stream.
  A Postgres stream of a tenant hears every tenant, because a frame names
  no run.
- An unscoped request in a fleet follows every file, as a Postgres stream
  listens to each shard. It follows the hub of the control file and of
  each slot file or tenant file that this process drives. A file that a
  driver of this process opens later joins the stream before the driver
  takes a command.
- A fleet file closes when it is idle. Its end leaves the stream open,
  and its next open joins the stream again.
- The stream polls each file on this volume that this process does not
  drive, each 500 ms (`change_feed::CHANGE_POLL`). A poll reads the size
  and the time of the file and of its WAL. Only a change of these reads
  the events table. The read counts the runs that gained an event since
  the last read. So a run in a file of a sibling process sends a frame
  within 500 ms plus the one-second frame gap. A tenant file that a
  sibling creates joins the poll within 5 s. The control file of a
  sibling joins it too, so a standby process serves the stream.
- A row change, such as a triage change or a search attribute upsert,
  appends no event. A trigger of the file adds one to the count in
  `harvest_row_marks` at each such change. A poll reads that count too.
  So a row change of a sibling process sends a frame, as on Postgres.
- A slot of another host is not on this volume, so no poll reads it. Each
  host with slot ownership adds the changes of the files that it drives to
  its own row of `harvest_fleet_change_marks` on the control database. It
  writes at most about five times each second. A poll reads the rows of
  the other hosts, and counts the growth of each row. So a run on another
  host sends a frame here within about one second plus the frame gap, as a
  Postgres stream hears every node.
- A file that moves between this process and a sibling can count one
  change twice. A frame is a hint to fetch the list again.

### Admin reads

The admin reads answer with the Postgres bodies, built by the same pure
steps. Each body names the shard of each file that it reads.

- `GET /admin/config` reports the configuration that the plugin started
  with. The payload caps and the usage limits come from the builder, as on
  Postgres. `tls` carries the policy of the process, its counters and the
  stored row, as on Postgres. `tls.stored` is `null` until an operator
  stores a policy. The runtime does not apply the payload caps of the
  builder. It enforces the engine defaults: 2 MiB for a workflow input, a
  memo, an activity input and an activity result, and 256 KiB for a signal
  payload. A workflow or activity type that declares a larger cap raises its
  own cap. So the cap fields report the configuration of the builder, not
  the limits that apply. The offload fields apply as reported: with a
  payload store, a payload over the threshold goes to the store, and a cap
  counts its reference, as on Postgres.
- `GET /admin/overrides` lists the schedule, run-default and activity
  default overrides, each with its actor, reason and time, as on Postgres.
  The run-default overrides live in the control file. Each start applies them,
  on the control file and on each tenant. Each failure applies their retry
  fields. The control driver reloads them when they are older than
  `RUN_DEFAULTS_TTL`. So a change in the control file reaches each tenant
  within one TTL. A failed read names the shard of its file in
  `unavailable_shards`, and `GET /admin/config` counts it. The activity default overrides live
  in the control file too, and each schedule applies them. See
  [Activity defaults](#activity-defaults).
- `GET /admin/preflight` runs the Postgres checks: `api_reachability`,
  `migrations`, `shard_availability`, `writer_lock`,
  `catalog_consistency`, `schedule_resolvability`, `worker_coverage`,
  `dlq_read_access`, `retention_visibility`, `admin_auth_boundary`,
  `history_ceiling_config` and `scanner_liveness`. The checks that read the
  file share the Postgres budget. `dlq_read_access` reads the dead-letter
  table and reports its row count, as on Postgres. The catalog, retention
  and history ceiling checks use the Postgres rules. The schedule check
  reads the stored schedules of the file. A file has no grants, so the
  write probe makes and drops a table in a savepoint that it rolls back.
  `writer_lock` fails when that probe fails, for example on a read-only
  mount. A front runs no probe, because it writes through the driver of
  its sibling. A front does not know the scheduler state of that driver,
  so the schedule check fails only on a local driver with no scheduler.
  In slot mode the file checks run on each slot file of the host too, as
  a Postgres preflight runs them on each shard. Each merged check takes
  the worst status and names each failed shard.

### Synthetic liveness canary

`HarvestPlugin::synthetic_canary` works as on Postgres. The build registers
a probe workflow for each configured queue, the probe activity, an interval
schedule and a retention override. `GET /admin/canary` answers the Postgres
body, built by the same pure merge. It needs harvest admin. A plugin with no
canary answers an empty, complete report.

A single file runs the probes of its one shard. In slot mode each slot
file is a writable shard, as on Postgres:

- Each slot file holds each probe schedule, and fires it once per
  interval. Postgres fires one probe on each writable shard. The control
  file runs no probe in slot mode. Its old probe schedules move to the
  slot files at the first boot, with their pause and override.
- The report has one probe for each configured queue on each slot. It
  reads a slot of another host through its owner. A slot that does not
  answer is in `unavailable_shards`.

With a Harvest per tenant, the control file and each open tenant file
run the probes:

- A tenant file gets each probe schedule when it opens, and fires it
  while the tenant is open. A probe schedule that the canary no longer
  has leaves the file at its next open.
- A probe is no wake deadline. So the wake sweep never opens a closed
  tenant for a probe, and the fleet can still close an idle tenant. A
  probe run that is in flight at the close keeps its run deadline, so the
  sweep can open the tenant once to end it.
- `GET {api}/admin/canary` reads the control file.
  `GET {api}/tenants/{key}/admin/canary` reads the probes of that tenant
  file, as its one shard `0`. The request opens the tenant. A tenant that
  was closed for longer than the staleness window reads `stale` until its
  first probe completes, one interval after the open.

On each backend the probe run starts on its probe queue, and the probe
input names that queue too. A process decides the probe run only when it
serves the probe queue, as a Postgres worker of that queue claims it. A
driver with no task market and no queue list serves each queue. With a task market, the decision goes to
a process that serves the probe queue. A probe of a queue that no process
serves times out, as on Postgres.

The run list hides the canary runs unless `workflow_name` names a probe, and
`GET /workflows/count` never counts them, as on Postgres.

### Run defaults

`GET` and `PATCH /admin/workflow-types/{workflow_name}/run-defaults` keep
the Postgres paths, bodies, status codes, refusals and audit rows. Each
needs harvest admin. Both backends use the same request, view and refusal
code. The override lives in `harvest_run_default_overrides` of the control
file, so only the control router serves the routes.

- A change and its success audit row commit in one write transaction. A
  failed audit insert rolls the change back and answers `500`. The app
  applies the change to its next start only after the commit.
- Each refusal adds one failed audit row, as on Postgres: an empty or bad
  body, an unregistered type, a cap that cannot apply and an invalid value.
- `recompute_in_flight` moves the SLA deadline of the open runs that have
  not breached. It keeps the start anchor and clamps to the run timeout,
  as on Postgres. It runs on the control file, as shard `0`, and on each
  tenant file, as the routing slot of its tenant. A file that does not
  open, or that another host owns, is in `unavailable_shards`. A newer
  change of the SLA stops the recompute and sets `superseded`.
- In slot mode the recompute moves the runs of each slot file and of the
  control file. Each file names its shard, as in
  [Shard ids in slot mode](#shard-ids-in-slot-mode). A file that fails is
  in `unavailable_shards`. A newer change sets `superseded`, and each later
  file then reads the newer value and moves no run.
- `concurrency_raise` keeps the Postgres shape and condition. Each run
  stores the limit of its type at its start, as a Postgres task row
  stores its cap. A higher override and a clear of a lower one raise the
  stored limit of each open run of the type, on the same files as the
  recompute. `raised_tasks` counts the raised runs. The raise never
  lowers a limit, so a lower override applies to the next start only. It
  runs again at each settle wait, as on Postgres.

### Activity defaults

`GET` and `PATCH /admin/activity-types/{activity_name}/defaults` keep the
Postgres paths, bodies, status codes, refusals and audit rows. Each needs
harvest admin. Both backends use the same request, view and refusal code.
The override lives in `harvest_activity_default_overrides` of the control
file, so only the control router serves the routes.

- A change and its success audit row commit in one write transaction. A
  failed audit insert rolls the change back and answers `500`, as on
  Postgres. The app applies the change to its next schedule only after
  the commit.
- Each refusal adds one failed audit row, as on Postgres: an empty or bad
  body, a reserved engine activity, an unregistered activity, a field that
  cannot apply and an invalid value.
- A change that names `max_concurrent` or `clear_override` sets the stored
  cap of each live task row of a remote activity with a code cap. The
  `cap_rewrite` report keeps the Postgres shape. The pass runs on the
  control file, as shard `0`, and on each tenant file, as the routing slot
  of its tenant. One writer holds the file during a batch, so
  `unresolved_tasks` is always `0`.
- The pass runs again at each settle wait, as on Postgres: 10 seconds,
  1 minute and 5 minutes. A settle pass sets a row that an app with a
  stale cache stored under the old cap.
- In slot mode the pass sets the rows of each slot file and of the
  control file. A file that fails is in `unavailable_shards`.
- `GET /admin/overrides` lists each stored override, and `GET
  /admin/config` counts them.

### TLS key exchange policy

`GET`, `PUT` and `DELETE /admin/tls/key-exchange-policy` keep the Postgres
paths, bodies, status codes and audit rows. Each needs harvest admin. The
row lives in `harvest_tls_policy` of the control file, so only the control
router serves the routes.

- A `PUT` stores `prefer-hybrid` or `require-pq`. A `DELETE` gives the
  decision back to the config of each process.
- A change and its success audit row commit in one write transaction. A
  failed audit insert rolls the change back. The process applies the new
  policy only after the commit.
- A body that does not decode and a blank actor each answer `400`. Each
  refusal adds one failed audit row, as on Postgres.
- Each process reads the row once per refresh interval, as on Postgres. A
  stored policy beats the config. A failed read keeps the policy that the
  process has, so an unreadable file never turns `require-pq` off.
- A refresh applies the row only when it changed since the last read. So a
  file with no row leaves the policy of the boot alone.
- Each change and each refresh apply through one revision fence per app,
  as on Postgres. The fence refuses a revision older than the newest one
  that it applied. So a change that applies late never undoes a newer row.
  A row with a lower revision, as from a restored backup, applies to a
  running process only after its restart.
- `GET /admin/usage` counts the starts, the terminal events and the agent
  cost ledger rows of each group, as on Postgres. The worker records an
  `ActivityStarted` for each attempt that it runs, so the activity metrics
  count each attempt.
- `GET /admin/version-gates/usage` and `/retirement-check` read the
  `version:` markers, as on Postgres. A run with no start time from an old
  file reads as the oldest run.
- `POST /workflows/{id}/replay-diagnosis` replays the stored history with
  the history policy and the app state of the drive. It writes nothing.
- `POST /admin/workflows/replay-canary` replays the newest running runs, as
  on Postgres. The body, the cap of `sample_size`, the report and the audit
  row are those of Postgres. Each history decodes with the codecs of the
  runtime. The replay uses the history policy and the app state of the
  drive. A `queue_name` samples only the runs that store that queue, as on
  Postgres. Each DAG runs as a unified DAG with a shadow
  workflow, so the canary replays a DAG run on that handler.

### Metrics

`with_metrics_scrape()` works as on Postgres. One `HarvestMetricsRecorder`
backs the engine of each driver and `/actuator/prometheus`. The runtime
records the starts, the run durations and terminal statuses, the activity
attempts, the timers, the schedule runs and skips, the retention passes and
the SLA breaches. It also records the continue-as-new and workflow retry
counters, and the metrics of each activity and child that loses a race, as
on Postgres. `harvest.activity.eager_start` counts each activity of a cycle
that could start its rows. A plugin with no scrape records on a no-op
recorder.

A run that a call ends outside a cycle records its terminal status at the
call, with no duration, as the Postgres route or scan that ends it. Such
calls are a terminate, a cancel of a paused run, a passed deadline and a
schedule overlap cleanup. A write that reaches a history cap and a start
that replaces its live prior are such calls too. Each one also reports the
unfinished update handlers of the run, as on Postgres. A pending cancel
that ends a run that no drive can advance records the `cancelled`
terminal, as the Postgres cancel route does. A parent-close cascade
records the terminal of each child that it closes, and reports the
unfinished update handlers of the child, as the Postgres cross-shard
cascade does. A session acquire with an input that is not a session id
fails the run. It records the `failed` terminal, as on Postgres.

The engine recorder also gets `harvest.admission.gates_active`. A create
and a lift on `/admin/gates` record it, as the Postgres routes do. The gate
store on the control database records the count of its own table. A file
records the count of its own gates and of the gate store. Each driver pass
records it at most once a second, as the Postgres gate refresh does. The
scrape recorder renders the gauge on neither backend.

A remote verdict records what an inline cycle records. Each signal that it
delivers records `harvest.signal.received`, and each update result that it
commits records the update counters and duration, with the labels of the
run. A remote start that finds no rate token records
`harvest.rate_limit.throttled{activity}`. So does a market publish that
defers a task for a missing bucket that no declared rate fills. An idle pass counts each activity
with a due task that waits for a token, as an idle Postgres poll does. Each
pass samples the rate-limit gauges once per gauge interval. The files of
one process share one board, so a gauge sums the tokens of a key over the
files of the process, as the Postgres sampler sums the shards.

The engine records differ from Postgres in two ways:

- A run records its duration once, when it ends. Postgres records one
  sample for each executor cycle, a suspended cycle included.
- Each label `queue` names the queue of the run or of the task, as on
  Postgres. A remote local activity names the queue of its run too.

A run records its start once, on its first drive, on every start path. A
restart does not count it again. A fork or a reset whose carried history
holds scheduled work records its start once on both backends. A
dead-letter redrive records no second start on either backend.

`GET /admin/metrics` serves the four queue gauges in the Postgres text,
built by the Postgres formatter. It needs no admin, as on Postgres. It
renders the signals of `GET /admin/queues/scaling`: the task counts of each
file and the live workers of the worker registry. The counts read the
activity tasks only. A workflow runs on the driver, so it has no task row.

### Queue admin routes

`GET /admin/queue-coverage`, `GET /admin/queues/scaling` and the three
fairness weight routes keep the Postgres paths, bodies, status codes and
audit rows. The Postgres read models build each body, so the two backends
cannot drift on a field.

- The coverage report reads each file as a shard. It counts the `PENDING`
  tasks of each queue with five sample ids, as on Postgres. A row of the
  worker registry polls a queue when its `queues` list names it. The row
  covers a file when its process drives the file, or may drive it. A
  paused queue goes to `excluded_paused_queues`, and a declared queue with
  no live poller goes to `unpolled_declared_queues`.
- In slot mode, each live registry row covers each slot. Its process
  claims a task of a queue that it serves from the task market of each
  slot, whichever owner drives the slot.
- An activity hold, a queue hold or a run pause puts each task in its
  scope that waits in the task market and that no file admitted back to
  `PENDING` in its file. So the pause holds it as it holds an inline task.
  Its start budget does not apply in the pause, and the resume credits
  the held time. An activity or a queue hold keeps its total deadline. A
  claim of its market row in the pause runs no body.
- A task that a driver hands to the task market stays `RUNNING` in its
  file. Each queue read counts it by its market row. A task that waits in
  the market is pending demand and backlog. A task that a process holds
  is in flight, and counts once. `GET /admin/metrics` counts the remote
  tasks the same way. The queue depth of
  `GET /admin/shards/health` and of `GET /admin/status` adds each remote
  task that waits and that a claim may start.
- A driver with no task market and a queue list from the code claims each
  queue, also a queue that the code does not declare. Its registry row
  names the declared queues and the queue of each activity, and sets
  `every_queue`. The report counts such a live row as a cover of each
  queue of the files that its process drives or may drive. Postgres has no
  such worker: a Postgres worker polls only the queues that it lists.
- `GET /admin/queues/scaling` adds the task counts of each file. Its
  `active_workers` counts the healthy `Active` registry rows that name the
  queue, as on Postgres. A healthy `Active` row with `every_queue` counts
  for each queue with tasks too. `?format=prometheus` gives the text of
  `GET /admin/metrics`.
- Each file keeps its own fairness weights, as each Postgres shard does. A
  weight write reaches each file, a slot of another host through the
  inbox. A write that misses a file is a `207`. A new key on a queue at the cap of 1,000 overrides is a `409`.
- A file resolves the weight of a key when it publishes a task to the
  task market, and the market row carries it. A weight write reaches a
  waiting row at its next publish. With `fairness_keys` on, a market
  claim orders by priority, then by the fair lag of the key. `state` in
  the answer of `GET /admin/queues/{queue_name}/fairness` reads the fair
  state of the market. Its rows name the control shard.
- `PATCH /tasks/{id}` writes each file, with the Postgres body, status
  codes and audit row. A task that waits in the task market takes the new
  priority there too.
- `GET /admin/queues/{queue_name}/eligibility` and
  `GET /admin/tasks/{id}/eligibility` call the reason rule of the Postgres
  routes. They read the worker registry, so they need the control
  database. A task that waits in the task market is pending. This backend
  has no sticky worker, and in one file each process may drive the file.
  So no row reports `sticky_owned_by_other_worker`, and one file reports
  no `wrong_shard_assignment`.

The plugin serves the eight `/admin/build-routing` routes with the Postgres
bodies, status codes and audit rows. Each write needs an admin, as on
Postgres. A policy, a ramp, a compat pair and a retired ramp id live in each
Harvest file, as each Postgres shard keeps them. A write reaches each file
and creates a missing slot file. A write that misses a file is a `207`. The
reads merge the files and name the diverged queues and pairs.

- A fresh start, a retry, a re-run and a fork at event 0 take the build of
  the queue policy. A child, a continue-as-new, a reset and a later fork
  keep the build of their source. Describe returns `assigned_build_id`.
- `[harvest.worker] build_id` is the build of the process. A driver decides
  and claims only a run that its build may run: a run with no build, a run
  of its build, or a run of a build that a compat pair names for it. A
  driver with no build runs no pinned run, as on Postgres.
- With a task market, a driver publishes each other decision and task with
  the builds that may take it. Only a process of such a build claims it.
  With no market, the run waits until a compat pair or a policy change lets
  the driver take it.
- The process that decides a remote cycle runs its user code. It runs each
  local activity of the cycle and resolves the defaults of each new
  activity. The verdict carries the attempts and the frozen defaults. So
  the driver needs no registration of either, as the Postgres claimant of a
  workflow task needs none. The frozen defaults include the rate and burst
  of a rate limit and the result cap. The driver adds the bucket with that
  rate, and the task row keeps the cap across a restart. Each step of a
  remote settle and of a remote task reads the frozen value first, and
  only a value that the frozen data lacks falls back to the registry of
  the driver. The result cap of a remote result is the exception: the cap
  of the serving process wins, as a later bullet states. The verdict also carries the type of each child and of the
  successor of a cross-type continue-as-new. So a child type that only the
  decider registers starts and completes, awaited or detached.
- A remote local body runs only after the driver admits it, as an inline
  cycle commits the batch before the body. The decider of the first
  decision runs no body of a fresh local activity. The driver settles the
  batch under the history caps, so a batch at a cap fails the run before
  any body runs, with the event, error, dead letter and metrics of an
  inline cycle. The next decision admits the body under the caps of its
  batch. A decision runs one attempt only, and a retry runs in the next
  decision. An update or another append that lands while the body runs
  then counts before the next body runs. So no body runs after an attempt
  whose commit reaches a cap. Each local activity on the market costs one
  more decision, and so does each retry with no backoff. Postgres runs
  each local activity inline, so it has no such step.
- No remote local attempt starts past the first deadline of the run, the
  run deadline or the chain deadline, as no inline attempt does. The body
  then runs on its own attempt budget, as on Postgres: the decision froze
  that deadline, and a pause can move it. The driver applies the deadline
  in force at the settle, so a run past it ends `TIMED_OUT`. A recorded
  fork runs no remote local body that its record cannot serve. The decider
  refuses the cycle with the rule of the settle, so the run fails before
  any side effect, as on Postgres.
- A local result that does not encode fails the run, as on Postgres. So
  the body never runs again. An inline attempt stores the codec error, as
  Postgres does. A verdict that does not seal or open keeps each attempt
  with no output, and its settle fails the run. Its error starts with
  `payload codec failure:` too, but it names only the kind of the codec
  error. A codec message can hold any text, so it never goes on the wire.
  So no plaintext reaches the control database.
- In slot mode, the decider of each process takes the router and the
  occupancy probe of the fleet, as each slot driver does. So a child of a
  remote cycle gets its slot.
- The settle of a verdict reads the clock of the driver. So a timer of the
  verdict runs its full duration after a wait in the market, as a Postgres
  commit anchors at `NOW()`.
- A verdict that appends nothing parks the run. The driver publishes no new
  decision of it until a signal, a due timer or a cancel arrives. A wait
  that ends with no new event publishes again, as Postgres wakes the
  waiter. That covers a mutex release for the first waiter of the key, the
  close of an awaited run, and a task that the driver can claim again after
  a backoff, a rate limit refill or an operator resume. A task that a
  concurrency cap or a cost hold skips does not end the wait, so its run
  publishes again only when the gate lets a task go. A settle that rolls back, such as a child over its quota,
  parks nothing, so the run tries again after its backoff.
- A run has one decision at a time. Input that arrives while it is out
  waits for its verdict. A verdict whose local activity ran settles with
  its attempts, also after that input or a pause and resume. It also
  settles after an event of another writer: an update and its result, a
  remote activity result, an operator activity failure, a child result or
  an outbox outcome. So no foreign event runs the body twice. Postgres
  appends a local attempt after the foreign events that took its event
  id, so the body runs once there too.
- A verdict row goes once its decision no longer waits. A settle of a
  verdict whose local body ran keeps the decision when it fails, and the
  row stays `DONE`. The next sync gives the same verdict again, so the
  drive publishes no fresh decision. A verdict that ran no body loses its
  decision when it reads a stale view, or when its settle fails for a
  reason other than a storage fault. Its row then goes
  in the same sync, and the next drive publishes a fresh decision. A
  failure after the batch commits makes the retry append only the local
  attempts that history lacks. A verdict of a paused run keeps its row the
  same way until the resume. A fault that never ends keeps the run where
  it is, as an inline cycle with the same fault stays, until an operator
  closes the run.
- A restarted driver adopts each pending, claimed or posted decision row
  of its file. It publishes no fresh decision of the run, so no second
  claim runs the body, and the posted verdict settles. A tail that only
  foreign appends moved since the publish does not stop the adoption. A run with more than one
  row adopts the last one that its driver published, and the older rows
  go. A row of a closed run goes. Postgres retries a failed commit
  of a local result in place. A worker keeps a result that outlasts those
  retries for 10 minutes, and its next claim of the task commits that
  result and runs no body. A claim of another worker process, or a claim
  after a restart, runs the body again. That is a Postgres gap.
- The claim of a decision of a run with a concurrency key waits for the
  driver of its file. The driver admits it while the key has a free slot,
  as a Postgres claim counts the claimed workflow tasks of the key. At a
  full key, the driver drops the decision and the row goes. The run
  publishes again once a slot frees. A pending row and a returned claim
  hold no slot, as a Postgres task in `PENDING` holds none. A restarted
  driver runs no keyed cycle before its first sync adopts the claimed rows
  of its file. A decider of a wire revision below that of the driver
  never claims the row, see the decider revision rule below. A
  decision of an older driver asks for no admission, and its claim decides
  at once. So it holds its slot from the adoption to its settle. A dead
  claim that waits for its admission ran no decision. The sweep puts it
  back to `PENDING` with no crash strike.
- The limit of a keyed run is the limit that its start stored, as a
  Postgres task row keeps its cap. In a rolling deployment, a driver whose
  build registers a wider limit keeps the frozen limit of a child. The
  `PATCH` of an override raises the stored limit of each open run, as the
  Postgres raise pass lifts each live task row. A clear raises it to the
  code limit. A lower override changes no stored limit. A paused run gives
  back the slot of its admitted local activity. A claim of its decision
  during the pause gives the slot back to no body. After the resume, the
  body waits until the key has a free slot again.
- A decision runs in the fleet scope of the file of its run. So a local
  activity of a remote cycle sees its tenant or slot through
  `HarvestTenant::current()`, as an inline one does.
- A decision carries the workflow task budget of its driver. The decider
  bounds the body with it, on its own clock, so a slow network strikes no
  run. The serving process beats the claim every 5 seconds while it
  decides, beside the body. So a slow beat write takes no time from the
  budget. The driver cuts a claim with no beat for twice the budget, so a
  decider that blocks its thread holds no run for ever. Each cut counts as
  an inline cut: one strike, `harvest.workflow.task_timeout` with the queue
  of the run, and a `WorkflowTaskTimeout` dead letter at
  `poison_pill_threshold`. See
  [the backend guide](sqlite-backend.md#workflow-task-timeout-issue-494).
- A verdict of a decider before wire revision 1 settles only when its
  local body ran, see the decider revision rule below. The older decider
  rules here apply to such a verdict. A verdict of an older decider
  carries no rate. A driver that does not
  register the activity then adds no bucket. A start whose bucket is
  missing and whose rate is unknown fails closed, as on Postgres. It takes
  no token, and the task waits until a bucket exists or a deadline ends it.
- A cancel seal counts a task row with frozen defaults as a registered
  activity, so it records `CancelSealed`. A fork override reads the
  result cap that the source run recorded on the `ActivityScheduled` of
  that occurrence, as on Postgres. A source event with no recorded cap
  falls back to the registry of the process that serves the fork. The
  pacing override routes of `/admin/rate-limits/{activity_name}` read the
  registry of the process that serves the route. So an activity that only
  a process of another build registers is a `404`, as on Postgres.
- A remote result carries the result cap that the serving process
  registers. That cap wins over the cap of the task row, as a Postgres
  worker reads its registry when the result comes back. A result of an
  older serving process carries no cap. The cap of the row then applies,
  and the registry of the driver fills a row with no cap.
- The settle of a remote result commits the start of the attempt, the
  refund of a short circuit and the last heartbeat in its finalize
  transaction. A settle that fails writes none of them. The market keeps
  the result and settles it again, so each one lands once. A Postgres
  worker writes the start once, in the start transaction of its claim.
- A live chunk of a remote activity reaches the stream of its run. Each
  heartbeat flush of the claim writes the waiting chunks to the market
  row. The driver of the file reads them at its next sync and hands each
  one to its own stream hub once, before it applies the result. A write
  holds the chunks of the write before it too, so a sync that misses one
  flush loses no chunk. A chunk arrives up to one flush interval late.
- A local activity sends its live chunks on each path, as a Postgres local
  activity does. An inline local activity hands them to the stream hub of
  its driver. A remote decider writes them to the decision row at each
  beat of its claim, and the driver relays them as it relays the chunks of
  a remote activity, before it applies the verdict.
- A completion trigger of a run that a remote verdict closes reads the
  target type of the decider. Each decision carries the triggers of its
  type. The decider plans each fire with its own schema, and freezes the
  schema and the type of each target that it registers. It plans a fire
  for each close that the settle can seal. A pending cancel seals
  `CANCELLED` over a cleanup that completes or fails, and a deadline that
  passes before the settle seals `TIMED_OUT`. The fire and the
  outbox relay of the driver read the frozen target first. A verdict of an
  older decider carries none, so its fires read the registry of the driver.
  A close with another state or another error than the decider planned,
  such as a history cap failure, reads none too. A fire or a relay of
  another input than the decider planned reads no frozen keys. A trigger
  mapping that changed before the settle gives such an input. Its start
  keeps the other frozen values, and resolves the keys with the key
  expressions of the driver. A driver with no key expression waits in the
  outbox until it registers the type. A frozen target of an older decider
  has no input digest. It matches no input, so the driver resolves its
  keys in the same way. The input
  digest takes the codec rule of the input next to it. A verdict seals it
  under the event rule, and an outbox row under the column rule.
- A session task never leaves its file, and its session lives on the
  driver. So the inline claim takes it whatever the build of its run, as
  a Postgres activity claim reads no build. A run of a build that the
  driver may not decide gets its session, or its `SessionAcquireTimeout`.
  The members of the session run on the driver too.
- Each decision names the lowest decider wire revision whose verdict the
  driver settles (`DECIDER_REVISION`, in the `revision` column of the
  row). A decider of a lower revision skips the row at its claim. A
  verdict of a lower revision, from a build that does not read the
  column, does not settle. Neither does a verdict whose decider build a
  compat pair no longer lets run the run, also when the operator revoked
  the pair after the claim. The driver drops such a decision, and the
  next drive publishes a fresh one for the builds of now. The rule does
  not apply to a verdict whose local body ran: that body never runs
  again, so the verdict settles. So in a rolling deploy no driver reads
  its own registry for a value that the decider had to freeze, and no
  decider of an older build runs a body that the driver did not admit.
- An update runs its handler in the driver. A run of a build that the
  driver may not run refuses the update with
  `SqliteError::UpdateBuildIncompatible`, and the route answers `409`. No
  event is written. A Postgres update runs in a workflow task, which only
  a compatible worker claims, so it waits instead. Retry the update once
  the driver runs a compatible build, or declare a compat pair for its
  build.
- `POST /admin/build-routing/retire` counts the open runs and the pending
  activity tasks of the build in each file. The worker counts come from the
  registry. SQLite has no decision task rows, so a pending decision is not
  counted.
- A failed audit write logs a warning, as each SQLite audit row does. On
  Postgres it is a `503`.

Describe returns the SLA fields of the Postgres row: `sla` as
`[seconds, nanoseconds]`, `sla_deadline_at`, `sla_breached` and
`sla_breached_at`. `GET /workflows?sla_breached=true` lists the breached
runs only.

Each list row and the describe carry the replay-divergence block of the
Postgres row: `nd_blocked_at`, `nd_block_reason` and `nd_block_count`. A run
with no block reads `null`, `null` and `0`. `GET /workflows?nd_blocked=true`
lists only the `RUNNING` runs that a divergence blocks. A cancel or a
terminate keeps a stale marker, so the filter leaves out an ended run, as on
Postgres. See [the runbook](runbooks/nondeterminism-block.md).

### Batch history export

`GET /admin/history/exports` shares its export loop with Postgres. One
module holds the order, the limit, the size cap, the failures and the shard
coverage. So the body has the Postgres shape.

- The order is by the time of the newest event, newest first, then by the
  execution id. A run with no event takes its close time or its start time.
- The `updated_after` and `updated_before` window uses that same time.
- Each file is one shard, and the export reads every file. A `shard_id`
  that no file serves reads no run. The shard is unavailable with the
  reason `shard pool is not configured`, and the status is `partial`, as on
  Postgres.
- `queue_name` is the stored queue of the run, as on Postgres. No start
  provenance is exported. The drive of a run feeds none to the workflow, so
  an export that carried one would make a replay diverge.
- `context_headers` holds the stored headers of the run, as on Postgres. A
  run with no headers exports `null`. This backend stores the headers in
  the clear, so no codec decodes them.
- A run over `max_bytes` is a failure in the body. The request still
  answers `200`.
- A slot of another host is read through its owner. See
  [Shard ids in slot mode](#shard-ids-in-slot-mode) for the bound on one
  history.

### Replay sample export

`GET /admin/history/export-sample` shares its export with Postgres. One
module holds the stratification, the byte budget, the manifest and the
response. So the bundle has the Postgres shape, and the replay-drift gate
reads it unchanged.

- Each workflow type gives its oldest runs by start time, or its newest
  with `order=newest`. Ties go by execution id. A run with no start time
  sorts at the Unix epoch.
- The share of each type is the smaller of `per_workflow` and the sample
  budget over the number of types, but at least one run. So each type
  keeps its whole in-flight count in the manifest.
- A canary run never enters the sample. The read compares the core canary
  prefix as a prefix, never as a `LIKE` pattern.
- A fixture carries the context headers and the queue of the run, but no
  start provenance, as on the batch export.
- Each file is one shard, and the sample reads every file. A `shard_id`
  that no file serves reads as unavailable. The body status is then
  `partial`, and the manifest status is `unavailable`.
- Two cross-shard cases of Postgres have no slot-mode test yet: the
  global cap across shards, and a shard that does not answer. Two logical
  shards on one database and a router shard with no pool do not apply
  here, because each slot is its own file.

### Payload decode on read

The history stores codec envelopes, as on Postgres. The runtime and the
reader use the payload codecs of the builder. `decode_payloads_on_read()`
opts the admin reads into decode, with the Postgres gate: the flag and an
admin caller. These reads then decode their response copies:

- `GET /workflows/{id}` and its by-id form: the events and the carry-over.
- `GET /workflows/{id}/history`.
- `GET /workflows/{id}/history/export`, `GET /admin/history/exports` and
  `GET /admin/history/export-sample` with `payload_policy=full`. A
  `redacted` export never decodes. The batch export and the sample write
  one audit row for the whole request.
- `POST /workflows/{id}/replay-diagnosis`. With the gate closed, only the
  identity codec decodes. Another codec then gives the Postgres `410`. The
  route reads each offloaded payload back from the store first, as on
  Postgres.
- The Vantage run page, `GET /ui/workflows/{id}`. It decodes the input,
  the output, the error and the data of each event, and writes its audit
  row with the source `ui`.

The DAG run graph, `GET /dags/{dag_name}/runs/{run_exec_id}`, has no gate.
It reads each offloaded payload back and decodes the events before it
builds the graph, as on Postgres. Its answer holds no payload.

A field that does not decode becomes an `_harvest_undecodable` marker, and
the read still answers `200`. Each read that meets an envelope writes one
`payload.decode_read` audit row with no payload in it. A caller that is not
an admin gets the stored envelopes.

With column encoding on, the input, the output and the memo of a run and
each signal payload hold envelopes, as on Postgres. Column encoding is off
by default, and the plugin has no switch for it. An embedder turns it on
with `PayloadCodecs::set_column_encoding`. With it off, a value with the
shape of an envelope goes in an identity envelope, as on Postgres.

These reads decode the run columns under the same gate:

- `GET /workflows/{id}` decodes the input, the output, the memo, the
  search attributes and the error of the run.
- `GET /workflows/{id}/result` and its by-id form decode the output and
  the error. A decoded read writes one audit row for the requested run.
- MCP `tasks/get` decodes the input, the output, the memo, the search
  attributes and the error of the run. A decoded read writes one audit row
  with the route `MCP tasks/get`.

- `GET /workflows/{id}/stack` and its by-id form decode the input and the
  checkpoint of each pending activity, as on Postgres. The input then meets
  the input cap and the response budget. A decoded read writes one audit
  row with the route `GET /workflows/{id}/stack`. With no decode, the input
  stays out and the checkpoint is the stored value.

The Postgres and the SQLite reads share one decode of the run fields, so
the two backends decode the same fields.

An activity task holds its input and its checkpoint in the column form, and
the attempt log holds the output of each successful attempt in that form.
An external handoff holds the column form of its input. The worker and the
task market decode them before the body runs.

`HarvestSqlite::result` decodes the output with the codecs of the handle,
as the Postgres `WorkflowHandle` does.

With column encoding on, the context headers of a run, a schedule input,
a schedule override input, the debounce, throttle and batch buffers and
their start options, and the payload of a batch signal job hold envelopes,
as on Postgres. The engine decodes each one before a run starts or a
signal goes out. The schedule reads return the stored input, as the
Postgres schedule reads do. The history exports decode the stored headers
under the read-path gate.

The rows of the task market hold the same envelopes as the file of the
run. The driver seals the input, the history and the context headers of a
remote task or decision. The serving process seals the heartbeat, the
result and each command payload, and it opens a payload in memory only.
A close of a run fails its remote work. The erase route deletes the market
rows of each erased run, and a driver sync deletes each row that no live
work names. The rotation sweep does not reach a market row. So do not
retire a key while the market holds a row sealed under it. A row that does
not open fails its attempt, and the next publish seals the work again.
The rows of the inbox of the control database hold the same envelopes.
The process that posts an op seals the payload of a cross-file signal,
the input and the context headers of a child start, and the body of a
front op. The driver that runs the op seals its outcome, and the outcome
of an awaited run too. Each side opens a payload in memory only. Search
attributes stay clear, as in the run row. So each process of the fleet
needs the same codec keys. A front op that does not open answers `500`,
and a relay op that does not open waits in the inbox until a driver with
the key reads it. A row written in clear before this change still opens.
The rotation sweep does not reach an inbox row, so do not retire a key
while the inbox holds a row sealed under it. An erasure tombstones the
fields of a row, sealed or not.

### Payload store

The plugin opens each SQLite file with the `PayloadStore` of the builder,
behind its `payload_offload_threshold`. Each payload field over the
threshold then goes to the store when the runtime appends its event, as on
Postgres. A local activity result goes to the store too, but a Postgres
worker keeps a local result inline. A local result that the store does not
take fails its run, so the local body never runs again. The history keeps a small reference, and a cap counts that
reference. A fan-out with the result writer stores each result in the store
too. Each reader of the plugin reads an offloaded payload back from the
store, so the history routes that decode payloads also inflate them. The
history page serves the stored rows with their references, as the
Postgres operator reads do. Retention deletes the blobs of the runs it
purges, and `payload_orphan_grace_secs` sweeps the orphaned blobs.

A store call runs to its end inside the write, so the file stays locked
during an upload. On a current-thread Tokio runtime, a store call must
finish without the reactor of that runtime. The plugin runs on a
multi-thread runtime.

With `sqlite_per_tenant`, the control file and every tenant file share
the one store. A blob is deleted only when no file references it, as
Postgres checks every shard. The orphan sweep and the purge release read
the control file and the Harvest file of each tenant database on disk,
open or closed. A file that cannot be read deletes nothing. The control
file runs the orphan sweep for the whole store, so a tenant file runs
none. A purge in a tenant still releases its blobs, with the same check.

A fleet with ownership keeps some tenant files on other hosts. The plugin
cannot read them, so the orphan sweep and the release delete are off, and
the log says so once. A fleet with `restore_missing` replication is the
same. A tenant can exist only in its replica, for example after a host
replacement. Its Harvest file comes back at its next open, with its
references. So the orphan sweep and the release delete are off there too.
A replicated fleet without `restore_missing` keeps the sweep. Do not
share the store with another app or
deployment. Its references are invisible here.

### Payload erasure

`POST /workflows/{id}/erase-payloads` keeps the Postgres body, status codes
and audit row. It needs harvest admin. It tombstones the payloads of a
terminal run and of its terminal children, and answers the Postgres
`EraseOutcome`. The erasure also tombstones the copies that this backend
keeps outside the events: the task input, its heartbeat checkpoint, the
output of a successful attempt and the input of an external activity
handoff. `GET /admin/external-handoffs` then serves the tombstone as the
input. It deletes each completion-trigger start of the run that waits in
the outbox, and `trigger_outbox_rows_deleted` counts them, as on Postgres.
It tombstones the payload of each completion delivery of the run, and
`completion_deliveries_scrubbed` counts them, as on Postgres.
See the PII erasure paragraph of
[the SQLite backend guide](sqlite-backend.md). A run that is not terminal,
or that is under an active legal hold, answers `409` with the Postgres
text. A held child is a skip in the
answer. A file has one residence, so the answer lists no prior residence.
The erasure reaches each trigger target that the run started, and lists
it in `trigger_targets`, as on Postgres. A live or held target is in
`skipped_trigger_targets`. A target starts in the file of its source, so a
tenant erasure reaches it in the tenant file. When a fires row names a
target in another slot file, the route erases that target in its own file
after the source file commits. A slot file that the route cannot open is
a failure in `failures` that names the source, as an unreachable Postgres
shard is.

The erasure also reaches each child in another slot file, as a Postgres
erasure with a pool reaches each shard. The relay row of the child names
it until the relay delivers its result. The history of the parent names it
after that. So a child whose result was delivered is erased too, and its
outcome is in `children` under its parent. The route erases each child in
its own file after the file of the parent commits. A file that another host
drives is reached through the front of that host. A child that the relay
has not created yet is in `skipped_children` with the state
`PENDING_START`. A slot file that the route cannot open, or a host that
does not answer, is a failure in `failures` that names the child. The
relay row stays. After the file of the child answers, the route tombstones
the input in the relay copy of the spec, in the file of the parent, as
the
[cross-slot child section](sqlite-backend.md#children-in-another-slot-file)
says. A failure of that step is a failure that names the child.

### Codec key rotation

Each driver runs one batch of the codec re-encryption sweep per tick, as
the Postgres timeout scanner does. The batch takes
`WorkerConfig::codec_rotation_batch_size` rows, and `0` turns the sweep
off. Register the new key with the payload codecs of the builder and make
it the active key. The sweep then moves each stored envelope onto it.

`HarvestPlugin::payload_codec_key`, `active_payload_codec_key` and
`encode_payload_columns` call the `HarvestBuilder` methods of the same
names, so they work on both backends.

`GET /admin/codec/rotation` keeps the Postgres body and needs harvest
admin. It reports the rows under each key id and the sweep cursor of each
file, by its shard. A failed read reports the shard as unavailable, never
as zero rows remaining.

Each driver reads the active key of its file on each tick, before its
sweep batch, as the Postgres timeout scanner does. The row of each process
in the worker registry advertises its codec capability, as a Postgres
worker row does: the keyed envelope version and the key ids that its
codecs hold. To activate or retire a key, pass each slot file, the control
file and each tenant file to `CodecKeyFiles`. For the live worker check of
an activation, pass the `RegistryLiveWorkers` extension of the app state.
The plugin installs it once its worker registry opens:

```rust,ignore
let workers = state
    .extension::<autumn_harvest_plugin::sqlite::RegistryLiveWorkers>()
    .expect("the worker registry is open");
files.activate_codec_key(&expected, &codecs, "k2", &*workers)?;
```

The source reads the registry on each pass of the activation. It keeps a
row under the Postgres liveness rule, `codec_key_state::is_live_worker`:
the status is not `Stopped`, and the heartbeat is at most twice the
heartbeat interval old. The heartbeat time comes from the clock of the
worker host, and the check reads it on the clock of the caller. So keep
the host clocks in step. A worker whose clock runs behind by more than the
window reads as stale and does not block. See the codec key section of
[the SQLite backend guide](sqlite-backend.md).

### Update-with-start

`POST /workflows/{workflow_name}/update-with-start` takes the Postgres body
and keeps its checks, in the Postgres order. Its reuse matrix is the one of
signal-with-start. A paused run refuses the update with `409`, as on
Postgres.

An update runs in the request on this backend. So the answer carries the
update result, as the Postgres default `wait_for_stage: "completed"` does.
A fresh run answers `201`, and an attach answers `200`. A failed handler
answers `409` with the ids, and the error in `result`.

A fresh start and its update commit in one transaction. So a refused
update, such as a validator rejection, starts no run.

With an `idempotency_key`, the update id derives from the key, as on
Postgres. A retry answers its first admission and its result, and writes
nothing.

Four rules differ:

- `wait_for_stage` takes `completed` only, and `timeout_secs` is refused.
  The update completes in the request, so there is nothing to wait for.
- `memo`, `search_attrs` and `execution_timeout_secs` are refused by name,
  as on signal-with-start. The `queue` of a fresh run is stored.
- A fresh start of a workflow with a throttle or a batch is refused with
  `400`. The Postgres route refuses only a debounce. An attach passes on
  both backends.
- An update with no handler writes nothing. Postgres admits it and then
  fails it. The answer is the same `409`.

### Start idempotency

`POST /workflows/{workflow_name}/start` takes a start key in the
`Idempotency-Key` header or the `idempotency_key` body field. The header
wins. The checks are the Postgres ones: an empty key, a key over 512
bytes or a key with the reserved `conn:` prefix is a `400`. A key with a
throttle, a debounce or a batch is a `400` too.

Two starts with one key and one workflow name return one run for the
window, 24 hours by default. `HarvestBuilder::start_idempotency_window`
sets it. A keyed answer carries `started_fresh` and `deduplicated`, as on
Postgres. A start with no key omits both. A dedup comes before the reuse
policy, so `reject_duplicate` answers the first run with `200`. A key that
another tenant committed is a `409` that names no run. The audit row of
the start records the key.

Each Harvest file holds its own `harvest_start_idempotency` table. The
claim and the start commit in one transaction, so a failed start leaves
no claim. A claim whose run retention removed is taken over by the next
start. The driver deletes expired claims each tick, one batch at a time.

In slot mode a keyed start with no `workflow_id` goes to the file that
the key picks, so each start of one key reaches one file. A start with a
`workflow_id` goes to the file of that id, as on Postgres. A key that
comes with a different workflow id each time can then reach two files.
A front sends the key with the start through the control inbox, and the
driver of the file claims it.

A committed key answers its run before each check of a fresh start, as
the Postgres committed-replay probe does. The route reads the claim after
the key check and the type lookup. So a retry still gets its run after a
later deployment adds an input schema, lowers the input cap or adds a
throttle. A retry under a raised admission gate gets its run too. So does
a retry with a completion callback target that the policy now refuses,
an empty `workflow_id` or a bad reuse policy. A retry with the
`Idempotency-Key` header and a body that does not parse gets its run as
well. The answer is `200` with `deduplicated: true`, and the audit row is
a `succeeded` start. `HarvestSqlite::admit` and
`HarvestSqlite::start` read the claim before the schema check too. A
front sends the read to the driver of the file. It sends a keyed start
without its own schema check, and the driver checks the input after its
claim read. A claim on a run of another tenant is a miss:
the start meets every check, and the tenant check refuses it. The start
transaction reads the claim again, so two first starts of one key still
give one run.

In slot mode and on a front, a body that does not parse routes by the
header key only, as on Postgres. A `workflow_id` in that body does not
move it. So the retry finds the claim of a first start that sent no
`workflow_id`. A first start that sent a `workflow_id` lives on the file
of that id. When that file is not the file of the key, the retry misses
its claim and gets `400`. A Postgres deployment with more than one shard
misses it in the same way.

In slot mode a keyed start goes to the file of its key or its id, never
to the file of a debounce or a batch key. So a retry reaches the file of
its claim after a deferral option is added. An empty `workflow_id` is no
business id, so a keyed start with one reads the claim on the file of its
key. A retry with an empty id then finds the claim of a first start that
sent no id, as on a Postgres deployment with more than one shard. A
fresh start with an empty id still gets `400`.

In slot mode only a replay can serve a start whose body does not parse,
or whose `workflow_id` is empty. So that start reads the slot file of its
key only when the file exists, and it never creates a slot file. A start
with no key, or a key with no slot file, gets its `400` from the control
file.

### Activity routes

Each route answers the Postgres body, status codes and texts, and writes
the Postgres audit row. The Postgres helpers build the activity list and
the handoff bodies, so a field cannot drift.

- `GET /activities` merges the registered activities with the activity
  holds. A held name that is not registered still shows.
- `retry-now` makes a backing-off task claimable now, with its attempt
  kept. A claimable task is a no-op `202`. Any other state is a `409`.
- `fail-now` fails a `RUNNING` task once, with a non-retryable
  `OperatorForceFailed` error. A repeat is a no-op `202`. The drain then
  finds the task gone and writes no second result.
- A heartbeat with no `extend_by_secs` extends the deadline by the window
  that the handoff recorded, as on Postgres.
- A handoff read reads every file and names the shard of each row. A
  `shard_id` filter that no file serves answers `status: "unavailable"`.

The driver runs one activity body or one command at a time. A fail-now
thus waits until a body in flight returns, and cannot stop a hung body.
On Postgres a fail-now from another process stops the wait at once. A
drive of a run also hands a `RUNNING` row with no body back to the claim.
So a fail-now finds a `RUNNING` task in practice only in a paused run.

### Reset, fork, rerun and batch routes

Each route answers the Postgres body, status codes and texts, and writes
the Postgres audit row. The bodies and the error maps are the Postgres
types and helpers, so the field set cannot drift.

- A reset answers `201` with the new run. A dry run answers `200` with the
  plan and writes no audit row. An invalid reset point answers `400` with
  the unresolved side effects and the nearest valid points.
- A batch reset and a batch operation preview read `status: "complete"`.
  A batch runs on the file of its request, so a preview names the shard of
  that file.
- A batch start answers `200` with each item result. An atomic batch with a
  bad item answers `409` and starts nothing. An atomic start that fails
  later also starts nothing, unlike Postgres. See
  [Batch operations](sqlite-backend.md#batch-operations).
- A batch operation answers `202` with its job id. A drive pass then runs
  one chunk of each open job.
- A DAG retry forks a `FAILED`, `CANCELLED` or `TIMED_OUT` run of the DAG
  at its failed node. It answers `201` with the new run.
- A fork answers `201` with the new run. It defaults to recorded effects,
  so it runs no effect again. A refusal answers the Postgres fork error.
  A live fork checks the stored completion callbacks of its source against
  the allowlist, as on Postgres. A value that does not decode answers
  `400`, and a refused target answers `422`. See
  [Fork a run](sqlite-backend.md#fork-a-run).
- A rerun answers `201` with the new run, and never echoes the input. An
  empty body clones the source input. A source that the gates refuse
  answers `409` with the Postgres text. A stored callback target that the
  allowlist now refuses answers `422`, as on Postgres. A reserved source type answers
  `403`, a DAG `400` and an unregistered type `404`. See
  [Rerun a run](sqlite-backend.md#rerun-a-run).
- Fork and rerun need harvest admin. The describe body of a run names how
  it started, in `start_source` and `start_source_ref`.

The audit store is a second connection to the Harvest file. So an audit row
commits after the write that it records, and a failed audit write never
fails the route. The Postgres reset route answers `503` when it cannot
write its success row.

### Pause routes

Each pause route answers the Postgres body and writes the Postgres audit
row. The answers come from the provenance and audit helpers of the
Postgres routes, so the field set cannot drift. A queue or activity hold
reaches every file and names the shard of each one. See
[Shard ids in slot mode](#shard-ids-in-slot-mode).

- A workflow pause returns `200` with the run state and its provenance. A
  repeat pause returns the first provenance with `newly_paused: false`. A
  reason over 500 characters is a `400`. A terminal run is a `409`.
- A resume of a run that is not paused returns `200` with
  `newly_resumed: false` and `pause_duration_secs: 0.0`.
- A pause or resume of a `FAILED` run with a live retry acts on the retry.
- A by-id call names the resolved run in `X-Harvest-Execution-Id`. A
  failed resolution writes one failed audit row on the `name/id` target.
- An activity pause without a reason stores the Postgres default reason.
  A body `actor` labels the hold, and the audit row keeps the caller. A
  registered local activity takes no task, so its pause is a `400`.
- A queue pause with a `shard_id` holds the file of that shard, and
  `scope_shard_id` reads `null`. A shard that no file serves is the
  Postgres `400`.
- A queue hold holds the activity tasks of the queue. It also holds the
  decision cycles of each run on it, as a Postgres hold holds its workflow
  tasks. A diagnosis of a held run that a drive has work for reads
  `workflow_queue_paused`. An activity task of a held run on another queue
  still runs, as on Postgres.
- `held_task_count` and `released_task_count` count the held activity
  tasks and the held decision cycles. A run counts when its next drive has
  work: a first drive, a staged signal, a due timer, an unread cancel
  request, or a result as the newest event. Postgres counts the `PENDING`
  workflow tasks of the queue in the same place. A run whose drive read a
  result and added no command still counts here until its next event. See
  [the held count](sqlite-backend.md#pause-an-activity-type-or-a-queue-issue-2938).

The rules of each hold are in
[the backend guide](sqlite-backend.md#pause-an-activity-type-or-a-queue-issue-2938).

### Dead-letter routes

The dead-letter routes keep the Postgres paths, gates, bodies, status
codes and audit rows. They parse each request with the Postgres parsers,
and the shared `dlq_model` code filters, groups and caps the rows. The
runtime methods are in
[the backend guide](sqlite-backend.md#dead-letters).

- `GET /dead-letters` lists the rows, newest first, as a plain array.
  `limit` is 50 by default and at most 200. `owner` keeps the rows of one
  triage owner. Each row has the `runbook_url` of its workflow type.
- `GET /dead-letters/aggregate` takes the Postgres query keys, merges
  the partial of each file and answers `status` and
  `unavailable_shards`.
- `POST /dead-letters/replay` and `/discard` take the Postgres filter,
  `dead_letter_id`, `task_type` and `shard_id`. An empty selection is a
  `400` with a failed audit row. A dry run writes no audit row. A form
  post redirects with a flash, and its audit row has the `ui` source.
- `POST /dead-letters/{id}/replay` answers `202`. A malformed id is a
  `400`, an unknown id a `404`, and a run that is not running a `409`.
- `POST /dlq/redrive` reopens each `FAILED` run of the matched rows.

A route reads and changes each file of its request, as a Postgres route
spans the shards. One Harvest file is shard `0`. A tenant route reads the
file of its tenant only. Read the dead letters of each tenant through its
own tenant route. In slot mode a route reads each slot file and the
control file:

- The list merges the rows of each file, newest first, and keeps the
  newest `limit`. The list reads a slot of another host through its owner.
  The aggregate merges the partial of each file. A file that fails to
  read makes the answer `partial` and names its shard. For the aggregate,
  a slot of another host is such a file. The list then answers the
  Postgres envelope with `dead_letters`, `status` and
  `unavailable_shards`.
- A bulk call and a redrive cap their rows over all files, in shard
  order. A file past the cap only counts its matches, so `matched` counts
  every file. A call over several files gives each file the spread window
  of all its rows, as on Postgres. A `shard_id` selects the rows of that
  file. A shard that no file serves selects no row.
- The single replay acts in the file that holds the row. A history cap
  writes the row into the file of its run, so that is the slot of its
  exec id. An id that no file holds is a `404`.
- A file that fails to open fails a write, as an unreachable Postgres
  shard does. A slot with no file holds no row, so a write never creates
  one.
- A write on a file that another process drives goes through the inbox
  to that driver, as a front start does. A replay refusal keeps its
  status and text across the inbox.
- A bulk call, a redrive and a single replay reach a slot of another host
  through the inbox too. The owner of the slot counts, finds and changes
  its rows. A missing slot file there holds no row.

A run here has no task row, and the drive pass drives each running run.
So a replay of a `workflow` row deletes the row and enqueues nothing. The
single replay answers the run id as `task_id`. A replay of an `activity`
row puts its activity back on the queue, as on Postgres, and answers the
id of the new task. A row whose run is gone is a `404`, as on Postgres.

A `CALLBACK` row redrives its completion delivery, as on Postgres. The
single replay then answers the delivery id as `task_id`. A delivery that
is not `FAILED` is a `400` with the Postgres text. A bulk replay spreads
the redriven deliveries over `spread_secs`. A run row ignores the window. A list row reads
its runbook from the registered workflow type, which is the value that
Postgres copies at the start.

### Admission views

Each view reads every file through `SqliteReader` and answers the
Postgres body. Each row carries the shard of its file. A held start names
the queue of its admission, as the Postgres `queue_name` column does. A
row held before the queue was stored names `default`, the queue of its
fire.

- `GET /admin/concurrency` counts the open runs of each key, as a
  supersede counts them. A `defer` holds no task here, so `pending` is 0.
  Each type reports its code limit, the stored override and the effective
  limit, as on Postgres. The route reads the stored overrides of the
  control file. A failed read answers `503`, as on Postgres.
- `GET /admin/quotas` counts the runs, the history bytes and the dead
  letters that a quota check counts. A key with dead letters and no open
  run has a row, as on Postgres. `limits` holds the effective caps, and
  `override` names the stored override with its reason, actor and time.
  `override_source` is `table`. A failed read of the control file shows
  the cache of the app instead, with `override_source: cache` and no
  reason, actor or time, as on Postgres.
- `GET /admin/debounce`, `GET /batches/pending` and `GET
  /admin/start-throttle` list the held starts. The `id` of a debounce or a
  batch is a UUID v5 of its type and key.

An override of a start throttle replaces the declared rate or burst of the
static bucket of a type until its `ttl_secs` ends. The cap is one day, as on
Postgres. A start, the fire pass and the wake read use it. A type with a key
expression answers `409`, and a type with no throttle answers `404`.

### Admission gates

The gate routes answer the Postgres bodies, status codes and texts, and
write the Postgres audit rows. The gates are rows of the Harvest file, so a
gate binds each process on the file, and it survives a restart.

Postgres keeps its gates in one store, and a start on each shard reads it.
A fleet app keeps them in `harvest_fleet_admission_gates` on the control
database, which each host and each process of the fleet shares. Each slot
file, each tenant file and the control file reads those gates beside its
own gates. So a gate of the control route binds a start that lands in any
file of any host, a front start too. Each host lists the same gates with
the same ids. At its open, the control file moves the gates of an older
build to the control database, with their ids. The move keeps each gate,
also past the cap of `MAX_ACTIVE_GATES`. Each host of an older build had a
cap of its own, so the gates of many hosts can pass the one cap. A dropped
gate would admit the starts that an operator blocked. Over the cap, a
create answers `429` until an operator lifts gates under the cap, and the
open logs a warning with the count. Postgres has one store, so its gates
never pass the cap. The store opens the file that the pool of the app
opened. SQLite names that file after it decodes the URL. So each spelling
of one control database, such as a percent escape, the `localhost`
authority or a query, gives each host the same table. A fleet app with an
in-memory control database keeps its gates in the control file. No other
process can open that database, so its fleet has one process and one gate
store. A fleet of many hosts needs `database.fleet`, and autumn-web takes
a file-backed SQLite control database only there. The SQLite plugin builds
autumn-web for SQLite, which opens no Postgres control database. So a slot
fleet has no Postgres control database to hold the gates. A gate of a
`/tenants/{key}/..` route stays in that tenant file, and binds that file
only. A create or a lift that the control database refuses answers `503`
and writes a failed audit row for a create. No host applies it, and a
retry applies it once. A store that does not answer fails closed, as on
Postgres. A fresh start answers `503` with the nil gate id. A schedule
fire waits for the next tick. A throttle fire, a completion trigger and its
relay match the gates of their own file and of the last good read of the
store, and go on. A Postgres replica matches its cached gates the same
way.

- `GET /admin/gates` lists each gate that is not lifted, expired gates too.
  Its `producers` block holds the Postgres contract entry of each start
  producer of this backend, the completion trigger and its outbox relay
  included. This backend has no transactional start, so the block leaves
  it out.
- `POST /admin/gates` answers `201` with the gate. A blank reason is a
  `400`, and a full cap is a `429`. Each refusal adds one failed audit row.
- `DELETE /admin/gates/{id}` answers `{"lifted": true}`. A lift of an
  unknown or lifted gate answers `{"lifted": false}` with no audit row.

A `queue` gate matches the task queue of the new run, as on Postgres. A
start takes the `queue` of its body, else `default`. A schedule producer
takes the queue of the schedule, and a rerun or a fork the queue of its
source. A completion trigger takes the queue of the trigger, else the
queue of the schedule of its target. In slot mode that schedule is in the
default slot file, and a trigger of another slot file reads it there, as
Postgres reads the default shard. With ownership on, the read of a default
slot of another host goes through the control inbox, and that host answers
from a reader of the file. The read works on each Tokio runtime flavor.
On a current-thread runtime it runs on a thread of its own. An owner that
does not answer within two seconds is a lookup error, so the trigger takes
`default`, as on Postgres. The read blocks the slot driver inside its
terminal transaction. So after a read with no answer, the probe asks the
owner again only after ten seconds, `REMOTE_BACKOFF`. Each trigger in that
window takes `default` at once. Postgres reads the default shard at each
trigger, so a trigger of that window takes the schedule queue there once
the default shard answers again.
A DAG
schedule takes the declared queue of the DAG, an operator cadence
included. A gate on `billing` refuses a start
on `billing` and admits a start on `default`. Its shard is the slot of a
slot file, else 0. A blocked start, signal-with-start,
update-with-start, rerun or fork answers the Postgres `503` body with
`gate_id` and `reason`. A blocked schedule trigger or DAG trigger answers
`503` with the gate text and adds a failed audit row. A backfill fails
each slot with the gate text. See
[Admission gates](sqlite-backend.md#admission-gates) for each producer.

### Circuit and rate-limit routes

Each route answers the Postgres body, status codes and texts, and writes
the Postgres audit row. The bodies are the Postgres types, so the field set
cannot drift.

- The circuit routes read the breakers of the runtime of the Harvest file
  for each request. The drain reads the same breakers, so a force holds the
  next claim of the activity. An activity with no breaker is a `404` with
  no audit row.
- `GET /admin/rate-limits` lists the activity buckets and the start
  throttle buckets, sorted by key. Postgres keeps both kinds in one table.
  One file is one shard, so `shard_disagreement` is always `false`.
- `POST /admin/rate-limits/{key}` sets the permanent baseline of any key.
  A start throttle key writes its throttle bucket. A later registration
  keeps the baseline.
- An override replaces the rate, the burst or both until its `ttl_secs`
  ends. The cap is one day, as on Postgres. The next claim uses it, so a
  waiting task runs at once. An unknown activity or one with no rate limit
  is a `404`, and a dynamic per-key limit is a `409`. Each refusal adds one
  failed audit row. An activity that only a process of another build
  registers is unknown to this process, so it is a `404`, as on Postgres.
- In slot mode the baseline and each override write the bucket of every
  file. See [Shard ids in slot mode](#shard-ids-in-slot-mode).

Breaker state lives in each process on both backends. On Postgres, a
force reaches the worker of the API process only, and that worker holds
the activity on each shard that it polls. In slot mode each runtime of one
process shares one registry. A force reaches the driver process of the
control file, so it holds the claims of each slot file of that process. A
tenant file keeps its own breakers. A tenant route forces the breaker of
its own tenant file only.

### Worker routes

The plugin serves `GET /workers`, `GET /workers/health`,
`GET /workers/drain-preview`, `GET /workers/{id}`,
`GET /workers/{id}/pinned` and `POST /workers/{id}/drain` with the
Postgres wire types. The filters, the health roll-up, the drain outcomes
and the drain audit rows follow Postgres.

- **Each process writes one row.** The table `harvest_fleet_workers` lives
  on the control database, or in memory when the app has none. A heartbeat
  task writes the row at `WorkerConfig::worker_heartbeat_interval`. A front
  writes no row. The row also keeps the fleet owner, the process id and the
  scheduler switch. The first open of a new build adds the `scheduler`
  column to an older table. Two processes can add it at the same time, and
  both still start.
- **`shard_assignments` names the files that the process drives.** Each
  slot file adds its shard, and the control file adds `65535` in slot mode.
  A single file is shard `0`. A tenant file adds no shard.
- **`driven_files` names each driven file, the tenant files included.**
  The row keeps the control file, each slot file and each tenant file.
  Under a slot owner a file also keeps the ownership epoch of its slot.
  `GET /workers/{id}` and `GET /workers/{id}/pinned` read the files that it
  names, so a tenant run counts on the worker that drives its file. A row
  from an older build names no file, so the routes read its shards.
- **A lost file ends the attribution.** A crashed process keeps its last
  row, and a sibling can drive its files before the row goes stale. So the
  detail and the pinned list keep a file of the row only while the worker
  still drives it:
  - A `Stopped` or stale worker names no task and pins no run.
  - Under a slot owner, the ownership row of the slot must name the owner
    of the worker, the epoch of the file and a live lease.
  - The process that serves the read knows its own files. A file that it
    drives is no file of another worker. The worker itself names only the
    files that it drives now.
  - Another row that names the file with a newer epoch, or with a newer
    heartbeat when an epoch is missing, takes the file.
- **A row goes stale on two signs.** Its heartbeat is older than twice the
  heartbeat interval, and its beat counter stays the same for that window
  on the monotonic clock of the reader. So a step of a wall clock does not
  flag a live worker. The first read of a process starts the window.
- **A drain stops new slot opens.** The draining process opens no new slot
  or tenant file, so a sibling takes it. At the deadline the process closes
  its open slot and tenant files, and the sibling takes their locks. The
  row then reads `Stopped`. A drain with no deadline uses
  `WorkerConfig::shutdown_timeout`.
- **The detail names the market claims.** `GET /workers/{id}` also names
  each task market row that the worker holds, as a Postgres worker names
  each row that it claimed. So a serving process names its remote tasks,
  though it drives no file of them. The sweep returns the claims of a dead
  worker, so a stale worker names them only until the sweep.
- **The row records two more facts.** `every_queue` marks a driver with no
  task market whose queue list comes from the code: it claims each queue.
  `task_stats` holds the recent task outcomes of the process for the
  outliers of `GET /admin/status`. The first open of a new build adds both
  columns to an older table, also when two processes open at once.
- **A drain stops the market claims.** The draining process claims no new
  activity or decision from the task market. `in_flight_count` counts its
  claims in flight. At the deadline each such claim stops its body and goes
  back with no crash strike, before the row reads `Stopped`. See
  [The task market](sqlite-backend.md#the-task-market-issue-2948).
- **The control file keeps its driver.** A drain does not hand over the
  control file or a single Harvest file. So after the deadline the process
  still runs their tasks, although its row reads `Stopped`. Stop the
  process to hand them to a sibling.
- **A lapsed remote owner reads as partial.** In slot mode each slot whose
  owner row in the ownership store has an expired lease adds an
  unavailable shard. The list then answers the Postgres partial envelope.
- **Pinned runs are the running runs of the driven files.** A SQLite file
  has no sticky lease. So `sticky_until` is the time when the worker goes
  stale, capped at the drain deadline. The stale time follows the test of
  the detail on the clocks of the reader, so a host clock that runs behind
  does not empty the list of a live worker. Once that time passes, the list
  is empty, as a Postgres row past its sticky lease. Each row reads its
  `state` and its `queue_name` from the run, as on Postgres.
- `in_use_sessions` reads `0`. The session routes read the sessions of
  each file.

### Agent answers

A name under a reserved prefix, such as `tool_approval:`, answers an agent
wait (issue #2972). The SQLite API follows the Postgres rules of
[Agent answers](management-api.md#agent-answers-issue-2972):

- The signal route, the by-id signal route and signal-with-start refuse a
  reserved name with `403` `reserved_signal_namespace`. The MCP tool
  `signal_{wf}` calls the signal route, so it refuses too. MCP Tasks shows
  a reserved wait as text and refuses an answer to it.
- Start, signal-with-start, schedule create and the DAG trigger refuse the
  reserved workflow type `agent_compensation` with `403`
  `reserved_workflow_type`.
- A key under `agent_answer:` gets `400` on the signal routes and on
  signal-with-start.
- The answer routes deliver an answer, a demotion clear (#3005), a
  reconcile verdict (#3029) or a live undo (#3045). Each one takes the Harvest
  admin gate as a route layer, so it needs the answer grant: the `admin`
  scope or a role that names the route. The by-id form reaches a durable
  agent by its business id.
- `POST /workflows/{id}/agent-compensation` starts the post-terminal
  undo of a run tree (#3049), under the same gate. It refuses a child root
  with `400` `not_root`, and stamps `requested_by` with the audit actor.
- Each refusal writes one failed audit row to the Harvest file, under the
  operation of its route. Each answer request writes one
  `workflow.agent_answer` row. A tenant route names the tenant in the row.
- The webhook and connector trigger refuses a reserved name and a reserved
  type with the same `403`, and writes no row, because it has no request
  context.
- One difference: a body that is not JSON gets `400` `undecodable_answer`
  with an audit row. On Postgres the request extractor refuses it first,
  with no row.

## Schedules and retention

Issue #2471 ports both. The driver runs them on the Harvest file, so they
add no second writer.

### Schedules

Declare a schedule in code with `HarvestPlugin::workflow_schedule`. The same
call works on Postgres:

```rust,ignore
HarvestPlugin::new()
    .workflows(workflows![nightly_report])
    .workflow_schedule(WorkflowSchedule::new(
        "nightly_report",
        Schedule::Cron("0 3 * * *".into()),
    ))
    .api("/harvest")
```

- **Code schedules.** The control Harvest upserts each one at boot. A
  boot keeps a stored slot and a stored pause. An unknown workflow or a
  field that SQLite cannot honour fails the boot and names it.
- **`harvest.scheduler_enabled = false`.** No slot fires and no code
  schedule is upserted, as on Postgres, where the scheduler does both. The
  admin routes still change the rows, and a trigger still starts a run.
  An unset switch is on for every process role, as the driver is (#2477).
  The app process is the only writer, so no other process fires its slots.
- **Admin routes.** `{id}` is a UUID v5 of the workflow name, so it is
  stable for that name. `POST /admin/schedules/workflow` creates or replaces
  an API schedule. A `PATCH` of an API schedule edits it in place. A `PATCH`
  of a code schedule sets an operator override (#2390), and
  `clear_override` returns it to code. A clear stands alone, as on Postgres.
  A `DELETE` of a code schedule is a `400`, because the next boot upserts it
  again. Each write adds one audit row. A tenant row names its tenant in
  `route_or_command`.
- **Pause.** `POST /admin/schedules/{id}/pause` stores its `reason` as
  `pause_reason`. A resume clears it.
- **Trigger.** `POST /admin/schedules/{id}/trigger` starts one run now with
  the stored input. Under `skip`, a schedule at its run limit answers
  `outcome: "skipped_overlap"`. A throttled workflow takes a token. With
  none free, the run is held and the route answers `outcome: "deferred"`,
  as on Postgres. The run counts against the next slot. Its
  `workflow_id` is `manual-<workflow name>-<millis>-<nonce>`. Postgres puts
  the schedule id where this backend puts the workflow name.
- **Fields.** A create and a `PATCH` take each field of the Postgres body,
  with the same validation and the same `400` messages. That includes
  `catchup`, `jitter_secs`, `calendar`, `skip_policy`, `end_at`,
  `max_runs`, `catchup_policy` and `retry_policy`. A calendar must exist,
  as on Postgres. A `queue_name` is stored, and each run of the schedule
  runs on it, as on Postgres. An API schedule gets the default jitter, as on Postgres.
- **Calendars.** `/calendars` lists, creates, replaces and deletes named
  calendars, with the Postgres status codes. Each write needs harvest
  admin. A built-in calendar cannot be deleted. In slot mode each write
  reaches every file, as each Postgres write reaches every shard. See
  [Shard ids in slot mode](#shard-ids-in-slot-mode).
- **Decisions.** `/admin/schedules/decisions` and
  `/admin/schedules/{id}/decisions` read the tick decision log, newest
  first, with the Postgres filters. Each row names the shard of its file.
  A single file is shard `0`. In slot mode the fleet log reads every file.
- **Preview and herd.** `/admin/schedules/{id}/preview`,
  `POST /admin/schedules/preview` and the
  [herd forecast](management-api.md#schedule-herd-forecast) (`/herd`) run
  the Postgres projection over the stored rows. The tick seeds its jitter
  with the schedule `{id}`, so a preview shows the times at which it fires.
  In slot mode the herd forecast reads every file.
- **Run history.** `/admin/schedules/{id}/runs` lists the runs of a
  schedule with their origin and slot, with the Postgres filters, cursor
  and merge. It needs harvest admin. The summary counts the `scheduled`
  runs only.
- **Backfill.** `POST /admin/schedules/{id}/backfill` takes the Postgres
  body and answers in the Postgres shape, with the same refusals. The
  Postgres planner plans the slots. Each run records the `backfill`
  origin. Each backfill adds an audit row and a log row. The schedule
  routes show the newest log row as `last_backfill`.

A tenant driver fires the schedules that its own file stores. Only the
control Harvest gets the code schedules.

### Retention

`HarvestPlugin::retention(..)` purges old terminal runs on SQLite:

| `RetentionConfig` field | On SQLite |
| --- | --- |
| `max_age_secs`, `overrides` | honoured: a type override wins, and a type with neither stays. A run under an active legal hold stays |
| `tenant_overrides` | honoured: a tenant override wins over a type override and over `max_age_secs`, as on Postgres. A tenant override alone starts the pass. A run with no tenant takes the type and global ages |
| `dry_run` | honoured: a pass counts and removes nothing. It counts at most 2,048 runs, and at most `batch_size` |
| `tick_interval_secs` | the interval of the pass. The first pass runs at boot |
| `batch_size` | honoured: a pass reads at most `batch_size` candidate runs, as one Postgres tick does on each shard. The next pass starts where it stopped. A purge transaction keeps at most 256 runs. The summary GC deletes at most `batch_size` rows in each write transaction, as on Postgres |
| `audit_retention_days` | honoured by the token and audit store |
| `payload_orphan_grace_secs` | honoured: each pass sweeps the orphaned blobs of the payload store of the builder, as on Postgres. The grace alone starts the pass. With `sqlite_per_tenant`, the control file sweeps for every file |
| `summary` | honoured: a pass demotes each removed run into a summary row, with the Postgres payload caps. Each pass then removes the rows past the summary age. A dry run writes and removes no row |
| `archival_timeout_secs` | honoured: it bounds each archive of the history archiver, as on Postgres. A timeout keeps the run |

`HarvestBuilder::history_archiver`, or `HarvestPlugin::history_archiver`,
ships each run to cold storage before a pass removes it, as on Postgres.
The document keeps the stored form of each payload, so a codec keeps it
ciphertext. An offloaded payload is inflated first. A failed or a timed-out
archive keeps the run and ends the pass. The next pass tries the run again.
A dry run archives nothing.

The archive runs on a task of its own, off the driver. A slow archiver then
delays no run. The driver reads a batch of 32 runs with their histories,
and commits it when the archive ends. The commit checks each run again in
one write transaction. A run that gained a legal hold, an open recorded
fork or a redrive in the meantime stays. Its archived copy then only leaks
a cold-storage copy, as on Postgres.

`GET /workflows/{id}/archived-history` reads the archive of a removed run
back from the archiver, as on Postgres. It is an admin route. It answers
the archived document, with each payload decoded under the read-path gate.
A missing archive answers `404`. No archiver, a write-only archiver, a
store error, a timeout or an archive of another run answers `503`. Each
archive keeps the tenant of its run, and a tenant file stamps its own
tenant on a run with no tenant. A tenant-bound caller and a tenant route
read only the archives of their tenant. An archive of another tenant
answers `404`.

The other fields tune Postgres machinery, such as partitions and the
task-queue janitor. They change nothing here.

- **One writer.** The pass runs on the driver in steps of eight batches of
  256 runs. The driver yields between steps, so a large backlog never holds
  it for long. A pass removes the events, tasks, timers, signals, attempts,
  ledger rows, logs, blob references and row of each run. Each step then
  deletes the blobs that no run references any more.
- **Each step resumes.** A step starts where the step before stopped, as
  the Postgres tick starts at its scan cursor. Runs that an open recorded
  fork reads can fill a whole step. The next step starts past them, so the
  pass reaches its end. A dry pass that stops early also leaves its cursor
  for the next pass.
- **`GET /admin/retention`** answers the Postgres `RetentionStatus`, with
  one shard: `deleted_count`, `candidate_count`, `deleted_by_workflow`,
  `summarized_count` and `last_error` of the last finished pass. A dry run counts its would-be
  deletes in `deleted_count`, as on Postgres. `oldest_age_secs_skipped` is
  always `null`.
- **`POST /admin/retention/run-now`** queues a pass, as on Postgres. The
  driver runs it on its next turn. In slot mode the call queues a pass on
  each file. A slot of another host gets the call through the inbox.
- **Every role.** The driver runs the pass on every process role. It
  ignores `[harvest.retention] run_on`, which places the Postgres janitor
  (#2478). The app process is the only writer, so no other process runs
  the pass.
- Each tenant file runs the same policy, with its own status.

## MCP, webhooks and connectors

Issue #2471 ports them. Each one starts its runs through the
`HarvestSqlite` handle of the control Harvest, not the Postgres start path.
The descriptors, the auth layers and the response shapes are the Postgres
ones.

- **MCP tools.** `start_`, `{wf}_status`, `signal_`, `{wf}_update_` and
  `{wf}_watch` call the SQLite management handlers. `status` and `watch`
  follow the retry and continue-as-new chain. `watch` polls the file every
  100 ms. It does not read the stream hub of the change stream. It sends a progress frame on each
  change of state. This backend stores no `current_details`, so a frame
  names the state, and `status` reads `current_details: null`.
  The plugin needs its `mcp` feature and `.mcp_tools()`. Without them, the
  plugin serves no tools and logs one `WARN` at build (issue #2609).
- **MCP tasks.** A task reads its live run and its open signal waits from
  the file. An answer is delivered with its input key as the signal key, so
  a retried answer is a no-op. A start key in `Idempotency-Key` or the task
  `_meta` dedups the start, as on the start route, so a retried create
  returns the first task.
- **Webhooks.** A delivery starts or signals through the handle, and
  answers the Postgres envelope. A `SignalsWithStart` target dedupes on the
  binding and the delivery id. The `queue` of the binding is the queue of
  a new run, as on Postgres. Each dispatch writes one audit row to the
  Harvest file.
- **Connectors.** The consumer loops start after the driver, and stop
  before it. The `queue` of a binding is the queue of a new run, as on
  Postgres. A poison message lands in `harvest_connector_dead_letters` in
  the Harvest file. A redelivery adds no second record. The loops record no
  metric, because SQLite has no telemetry registry. A `Starts` binding in
  `BrokerCoordinates` mode, the default, passes the key of the coordinates
  as a start key. So a redelivery starts no second run, also when the
  mapper gives it another workflow id, as on Postgres.

Before startup each surface answers `503`, never the Postgres path. A
webhook `503` releases its replay key, so the provider retries.

## Vantage

`.api(path)` also serves Vantage under `{path}/ui`. A tenant route serves
it under `{path}/tenants/{key}/ui`:

- `ui/workflows`: the runs, newest first, with the state, workflow and
  workflow id prefix filters, and a next-page link. A bad filter shows
  inline and is not applied. In slot mode the page merges the runs of each
  slot file and the control file. The owner of a slot of another host
  reads that slot. A file that no owner can read shows the partial banner
  of the Postgres page, with the shard of that file.
- `ui/workflows/{id}`: the run, its input, output and error, its first 50
  children, and its history in pages of 100 events. It links to the JSON
  routes and to the timeline. When an archiver is set, the `404` page of a
  missing run links an admin to its archive.
- The action forms of the run page: cancel, terminate, pause, resume,
  signal, reset, update and agent answer. Terminate and the answer form
  need an admin, and only an admin sees the answer form. Each form post
  goes back to the run page with a flash, and audits with the source `ui`.
  A refused signal, reset, update or answer renders the page with the
  typed values.
- The update form runs the update in the request, as the update route of
  this backend does. So the flash says that the update is admitted after
  its handler ran. An update with no handler is refused on the page.
- `ui/workflows/{id}/timeline`: the Gantt chart of the run.
- `ui/workflows/{id}/archived-history`: the archived history of a run that
  retention removed, with its first 1,000 events. It is an admin page, and
  it answers the statuses of the JSON route.
- `ui/schedules`: the schedules of every file, with the target, kind,
  paused, health and `shard_id` filters. The page has the bulk pause and
  resume, and the pause, resume, delete, trigger-now and preview of one
  schedule.
- `ui/dags`: the registered DAGs and their schedules. `ui/dags/{dag_name}`
  shows the recent runs, the run graph of the selected run and the
  schedule override. The retry confirm and commit need an admin.
- `ui/dead-letters`: the dead letters of every file, with their filters
  and the last events of each run, and the summary view with `?summary=1`.
  It is an admin page.
- `ui/workers`: the worker registry of the control database, with the
  fleet banner, the status, stale, shard and build filters, and the paused
  queue banner. The banner reads the holds of every file. A slot of a slot
  owner whose lease lapsed shows as a shard that the page cannot read.
- `ui/schedules/{id}/runs`: the run history of one schedule. It needs an
  admin, as on Postgres.
- `ui/schedules/{id}/backfill`: the backfill form of one schedule. It runs
  a dry run first, then dispatches and goes to the run history. Each stage
  writes the Postgres audit row with the source `ui`.
- `ui/admin/gates`: the admission gates that are not lifted. The lift form
  needs an admin. It lifts the gate with the actor `ui`, writes the
  Postgres audit row and goes back to the list.
- `ui/assets/live.js`: the live refresh script of the Postgres pages.
- `ui/build-routing`: the build policies, the reachability and the compat
  pairs of every file, with the queues and the pairs that the files
  disagree on. The set policy, declare, revoke and retire forms need an
  admin. Each form writes every file through the writes of the JSON
  routes, writes the Postgres audit row with the actor and the source `ui`,
  and goes back to the page.
- `ui/stored-dags`: the stored DAG pages, with the `stored-dags` feature.
  The store is global, so only the control router serves them, not a
  tenant route. The publish, activate and rollback forms need an admin and
  write the audit row of the JSON routes with the source `ui`.

The pages render with the Postgres render functions, so the two backends
show the same markup. A list reads every file of a slot fleet. A slot of
another host answers through its owner, by the inbox. A page of one run
or one schedule reads the file that holds it. A slot that no host answers
for shows as a shard that the page cannot read. A form post
passes the same-origin check and the #1802 mutation gate, as on Postgres.
`maud` escapes every stored value.

Each Vantage route of Postgres serves here. The test
`every_postgres_vantage_route_is_served_or_backed_by_a_listed_route_gap`
reads the Postgres Vantage router and sends one request to each route. A
route that answers `501` or `405` fails it, unless `ROUTE_GAPS` lists the
JSON route behind the page.

### Where the contract differs

- A cancel is cooperative. It answers `202` with `state: "RUNNING"` and
  `deferred: true`. The next drive ends the run. A repeat cancel answers
  `newly_cancelled: false` and the first reason.
- A route refuses a query parameter that it does not read with a `400`.
  Postgres ignores it. `/history` ignores it, as on Postgres. `/result`
  refuses it on both backends. A start option this backend cannot honour, such as
  `start_at`, is a `400`
  that names it. Neither is ever an empty `200`.
- An empty request body is the default body. Postgres needs a JSON body.
- A signal idempotency key dedupes across the whole run chain. Postgres
  dedupes it per run.
- `workflow_id` and `workflow_id_prefix` filter a listing on this backend
  only.
- An update completes in the request. `?wait=admitted` and `timeout_secs`
  are refused.
- An event written before #2489 has `timestamp: null`. A Postgres event
  always has a time.
- A start or a signal-with-start checks its body before the workflow name.
  So a bad body is a `400` where Postgres answers `404` for an unknown name.
- A cancel or a terminate cuts its trimmed reason to 500 characters. The run
  keeps the reason in its cancel state and in history, so the cap bounds that
  storage. Postgres keeps the whole reason.
- A cancel or a terminate body has no `failed_task_count`. This backend
  deletes the pending tasks of the run. It does not mark them failed.
- A run chain gives each run its execution id as `run_id`. This backend
  has no separate run id. A key with more than 256 runs answers the queried
  run alone, with `head_unknown: true`. Postgres reads the whole chain.
- A fail-now waits for an activity body in flight. The driver runs one
  body or one command at a time, so a fail-now cannot stop a hung body.
  A drive hands a `RUNNING` row with no body back to the claim, so a
  fail-now finds a `RUNNING` task in practice only in a paused run. See
  [Activity routes](#activity-routes).
- A stack lists no external handoff and has no worker id. A task stores no
  attempt start and no heartbeat time, so `start_to_close_deadline`,
  `heartbeat_deadline` and `last_heartbeat_at` are `null`. `scheduled_at`
  is the time that the next attempt may run, as on Postgres. For the same
  reason, an awaitable activity gets only its `schedule_to_close` deadline.
- A route that reads no query key refuses one: the schema, the interface,
  the run chain, the timeline, the awaitables and the stack.
- A timeline event written before #2489 has no time. It takes the time of
  the event before it, so it adds no duration.
- A row written before #2027 has no start time. A child, a tree node and a
  chain run then read `started_at` as the Unix epoch.
- `children` loads the descendants of the run to filter and sort them. One
  Harvest file holds the runs of one app, so the set is local.

## Auth, tokens, roles and audit

Auth works as on Postgres (#2469). The SQLite router goes through the same
admin-auth layer stack, `apply_admin_auth_layers`. Host auth from
`api_with_auth(path, mw)` runs outside it. The OIDC session boundary of
`api_with_oidc` runs outside that. So these options work as on Postgres:

- `enable_api_tokens`: scoped `hvst_` tokens, with `read`, `mutate` and
  `admin` scopes.
- `api_with_role_auth`: the read-only role (#776).
- `with_roles`: custom roles (#1978).
- `api_with_oidc`: OIDC login. The login keeps its principal in the
  autumn-web session.
- `with_authorizer`: the authorizer hook (#1803).
- `with_api_rate_limit`: the per-client rate limit (#1827).

The #1802 mutation gate refuses an anonymous mutating call outside `dev`.
`allow_unauthenticated_mutations()` opens it. `reuse_policy =
"terminate_if_running"` needs harvest admin access.

Tokens and audit rows live in the Harvest file, in `harvest_api_tokens` and
`harvest_audit_log`. A trigger refuses each `UPDATE` of an audit row.

- **Reads never wait.** The store reads on a read-only connection. In WAL
  mode a read never waits for a writer, so a token check never waits for
  the driver, which runs activity bodies inline.
- **Writes take turns.** The store writes on its own connection. Each
  store write is one short statement. Each driver transaction begins
  `IMMEDIATE`, so the driver and the store wait for each other on the busy
  timeout. Neither fails with `SQLITE_BUSY`.
- **Retention.** The store deletes audit rows older than
  `audit_retention_days` (90 by default), as on Postgres. It does so at boot
  and after each 256 audit writes. Zero, or a dry run, keeps every row.

Each of these writes one audit row:

- a token mint or a revoke;
- a deny of the token scope, a role, the authorizer or the tenant check;
- a sustained rate limit.

`GET /admin/audit` reads them, with the Postgres filters.

The tenant routes run the same stack, inside the `/tenants/{key}` nest. So
each layer sees the core route, and a read token reads a tenant. The
authorizer sees `{key}` as the tenant. A `x-harvest-tenant` header that
names another tenant is a `400`. With `api_with_oidc`, the session boundary
also runs inside the nest, so a tenant health route stays public.

To seed a first `admin` token offline, as `harvest token bootstrap` does on
Postgres, store its hash with `autumn_harvest_sqlite::SqliteAuthStore`:

```rust,ignore
let secret = autumn_harvest::api_token::mint_secret();
SqliteAuthStore::open("app.harvest.db")?.insert_token(&NewToken {
    id: uuid::Uuid::new_v4(),
    name: "bootstrap",
    token_hash: &autumn_harvest::api_token::hash_secret(&secret),
    scope: "admin",
    created_at: jiff::Timestamp::now(),
    expires_at: None,
    created_by: "bootstrap",
    tenant: None,
})?;
```

### Where auth differs

- **The audit rows of the workflow writes match Postgres.** A start, a
  signal, a signal-with-start, an update-with-start, a cancel and a
  terminate answer `503` when their `succeeded` row cannot be written,
  although the write took effect. A failed row, the row of a keyed replay,
  a pause and the operator routes stay best effort: a failed write logs a
  warning, and the call keeps its answer.
- **A webhook or connector start writes the row of the route that it
  stands in for.** On Postgres the trigger calls the start or the
  signal-with-start route, which writes a `workflow.start` or a
  `workflow.signal_with_start` row. The SQLite trigger writes the same row,
  with the actor of the trigger and the shard of the file that took the
  start, beside its `webhook.trigger` row.
- The token, audit and audit export routes serve the control Harvest. No
  `/tenants/{key}/..` route serves them.

## What the SQLite backend refuses

This list covers embedded mode. Split and external mode take the Postgres
path, which honours every option. Each of these fails the build or the boot
and names its issue. A silent
no-op would let an app believe a protection or a feature is on.

| Option or mode | Issue |
| --- | --- |
| `harvest.sqlite.path`, `sqlite_per_tenant()` or `sqlite_slots` with `harvest.mode = "split"` / `"external"` | [#2472](https://github.com/autumn-foundation/autumn-harvest/issues/2472): no effect in that mode |
| `sqlite_slots` together with `sqlite_per_tenant()` | both modes write slot keys to one wake table. See [Slot mode](#slot-mode) |
| `sqlite_per_tenant()` in an app with no `[database.fleet]` | [#2472](https://github.com/autumn-foundation/autumn-harvest/issues/2472) |
| `harvest.worker_enabled = false` with per-tenant files and no control database (no `database.url`) | the boot fails with an error that names `database.url`. A front sends each write through the inbox of the control database, so it cannot run without one. Postgres has no such refusal. A single file with no `database.url` keeps its inbox in a control file beside the Harvest file, so its front boots. A role that turns off `harvest.worker`, `web` included, does not stop the driver ([#2477](https://github.com/autumn-foundation/autumn-harvest/issues/2477)): only `harvest.worker_enabled = false` makes a front |

The `sqlite::parity` unit tests fail while the build refuses an option that
`OPTION_GAPS` does not list with its issue. They cover the options of the
plugin and of its builder, not the `harvest.*` configuration. `build_sqlite` destructures the
plugin with no `..`, so a new plugin option does not compile until its
author decides what SQLite does with it. The `route_parity` module of the
SQLite suite calls each route of the Postgres router. A `501` or a `405`
fails unless `ROUTE_GAPS` lists the route with its issue. Each guard also
fails on a stale entry, and `cargo xtask audit parity-gaps` fails a change
that adds one. See
[The parity guard](sqlite-backend.md#the-parity-guard-issue-2942).

These options do nothing on SQLite, because they tune Postgres machinery that
this backend does not have: `worker(..)` other than
`max_concurrent_sessions`, `labels`, `cost_hold`, `build_id`,
`workflow_task_timeout`, `poison_pill_threshold`,
`max_workflow_pause_duration`, the durable-route limits, the status
thresholds and `harvest.outbox.claim_ttl_ms`.

`load_shed` works on SQLite. The plugin samples the backlog of each
Harvest file, and a shed API start answers the Postgres `429` with
`Retry-After`. See
[Automatic load shedding](operations/load-shedding.md#sqlite).

A dispatched activity retries with the seeded jitter of Postgres. The
seed comes from the run id and the activity id, so a retry of one
activity waits the same delay on both backends. See
[Retry jitter](retry-jitter.md#sqlite).

A start-to-close timeout of an activity retries per the retry policy, as
on Postgres. The last attempt records `ActivityTimedOut { StartToClose }`.

`ramp_guard` runs on SQLite. The guard reads and clears each Harvest file,
and writes its audit row to the control store. A slot of another host
answers the guard through its owner. See
[Build ramp guard](operations/build-ramp-guard.md#sqlite) for the
differences from Postgres.

## Tests

`crates/autumn-harvest-plugin/tests/sqlite_plugin.rs` boots a real app on a temp
directory, with no Postgres and no Docker:

```bash
cargo test -p autumn-harvest-plugin --features sqlite,oidc,mcp,webhooks,connectors --test sqlite_plugin
cargo test -p autumn-harvest-plugin --features sqlite --test sqlite_plugin_fleet
cargo test -p autumn-harvest-plugin --features sqlite --test sqlite_plugin_agent
```

CI runs each suite in the `sqlite-plugin` job, with `oidc`, `mcp`, `webhooks` and
`connectors` on. One clippy step turns on `sqlite` alone, for the code that
those features turn off. The
`ops_parity` module covers schedules and retention. The `trigger_parity`
module covers MCP, webhooks and connectors, and runs only with those
features. The
fleet suite boots a tenant fleet. It covers each tenant's file and driver,
the tenant routes, a close, a reopen and a delete.
The slots suite, `sqlite_plugin_slots`, boots slot mode. It covers start
placement on each start surface, exec-id and by-id routing, `421`, `503`,
the layout row, a wake and children placed on another slot file.
The processes suite, `sqlite_plugin_processes`, runs two real processes on
one slot fleet root. It covers the standby boot, one driver for each file,
the crash takeover of a slot file and of the control file, and one
schedule fire for each slot.
The agent suite runs the overlay read suite of the agent crate on the
plugin, as a third backend. It covers ops, approvals and overlay reads
through the handle.

`tests/sqlite_plugin_split.rs` runs a SQLite app on a Postgres Harvest
database in split and external mode. It starts a Postgres container, or
uses `HARVEST_TEST_DATABASE_URL`. CI runs it in the `sqlite-plugin-split`
job:

```bash
cargo test -p autumn-harvest-plugin --features sqlite --test sqlite_plugin_split
```

The SQLite suite's `auth_parity` module runs the shared auth checks of
`tests/support/token_contract.rs`, `role_contract.rs` and
`oidc_contract.rs`. The Postgres suites `token_auth_integration`,
`custom_roles` and `oidc_login` run the same checks.

The SQLite suite's `wire_parity` and `read_parity` modules run the checks
of `tests/support/wire_contract.rs`. The Postgres suite of each route runs
the same check, for example `workflow_result_integration`,
`workflow_count_integration` and `lineage_tree_integration`. A change to the contract
changes that one file, and both backends then test it.
