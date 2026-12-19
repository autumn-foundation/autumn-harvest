# Upgrading: the write ledger of agent writes

Phase 5 of issue #2972 adds an opt-in write ledger. It records each
resolved write of a durable agent, and it can stream the records to a sink
of your SIEM. [The write ledger](../audit-export.md#the-write-ledger-of-agent-writes-epic-2972)
section of the audit export guide says what a record holds.
[`DESIGN-2972-5-ledger-export.md`](../design/DESIGN-2972-5-ledger-export.md)
holds the design. The phase ships in 0.12.0. Read this guide with the
[0.12.0 upgrade guide](0.12.0.md).

Phase 5 adds no `WorkflowEvent` variant, no writer of `harvest_events` and
no patch id. A run that does not opt in records the same bytes as before
and writes no ledger row. It ships on Postgres and on SQLite.

## What reaches every deployment

The ledger is off by default. Three changes reach a deployment that never
turns it on:

- **A Postgres migration.** Run it before you deploy. See
  [Run the migration](#run-the-migration).
- **A SQLite schema change.** Each open of a SQLite file adds the same
  three tables and their guards. No step is needed.
- **Erasure writes one marker row.** Erasure destroys the digest key of
  each erased run (issue #3075), on Postgres and on SQLite. It cannot tell
  whether the run opted in, so it adds a marker row with no key material
  to `harvest_write_ledger_keys` for each erased run with an execution row.
  An erasure of a run that only a summary keeps deletes its key and adds no
  marker. Retention deletes each key row with its run. On Postgres an
  erasure fails until the migration has run.
- **A SQLite file records its shard.** Each SQLite file draws a random
  shard once, when the open creates `harvest_write_ledger_file`.

## Run the migration

| Migration | What it does |
|---|---|
| `20261214173135_harvest_write_ledger` | Creates `harvest_write_ledger`, `harvest_write_ledger_keys` and `harvest_write_ledger_cursor`, the tables of the opt-in write ledger of agent writes (issue #3072). |

The migration creates new tables and locks no existing table. It sets
`lock_timeout` to 5 s. The ledger and keys tables stay empty until you
turn the switch on, except for the erasure markers. The switch alone
writes ledger rows and keys, with no export. The cursor table stays empty
until you attach an export.

A ledger row holds codes, ids, times and keyed digests only. A trigger
refuses every `UPDATE` of a row but the one stamp of the export claim. A
key row never changes. A cursor row never moves back and is never deleted.
Give the roles these grants:

| Role | Grants |
|---|---|
| A worker with the switch on | `SELECT`, `INSERT` and `UPDATE` on the three tables |
| Erasure | `SELECT`, `INSERT` and `DELETE` on `harvest_write_ledger_keys` |
| Retention | `DELETE` on `harvest_write_ledger_keys` |
| An operator who retires a cursor | `SELECT` and `UPDATE` on `harvest_write_ledger_cursor` |

## Turn it on after the roll

Turn the switch on only after every process runs this release. A process
of the previous release does two things wrong:

- It writes no ledger row for a call that it completes.
- Its erasure does not destroy the digest key. So the key of a run that it
  erases stays live, and a holder of the root can still test a guess
  against a digest of that run.

The switch is `WriteLedgerConfig`. Pass it to `HarvestBuilder::write_ledger`
on Postgres, to `SqliteRuntime::set_write_ledger` on SQLite, or to
`HarvestPlugin::write_ledger` on either backend.
`autumn_harvest_agent::reversibility::ledger::write_ledger_config` builds
one that names the write-path activities of the agent.
[Section 29 of the agent guide](../agent-adapter.md#the-write-ledger-phase-5)
shows the call.

## Keep the root and the keys apart

- The root seals the random digest key of each run. Keep it in your secret
  store, never in the database. `LedgerRoot::from_bytes` takes exactly 32
  bytes.
- The store keeps the root id beside each sealed key. Give each root its
  own id.
- To rotate, set a new active root and keep the old one with
  `WriteLedgerConfig::with_accepted_root` while its runs live. A key row
  never changes, so a rotation seals no old key again.
- A key whose root is in neither list stays sealed. Its run then records
  rows with no digest. So retiring a root shreds every key that it sealed.

## Stream the rows

`WriteLedgerConfig::with_export` attaches a `WriteLedgerExport`. Without
it, the rows stay in the store and no claim runs.

- The export needs a signing secret and an `AuditChainKey`. Keep both
  apart from the root.
- `try_build` refuses a ledger sink whose endpoint equals the audit webhook
  URL. Give each stream its own URL.
- The build checks no allowlist for the ledger sink URL. Use HTTPS, and a
  host that you control.
- A SQLite fleet tenant file streams under its own stream id. A tenant id
  over 36 bytes does not fit one, so that file records its ledger and
  streams nothing.
- The ledger has no redrive, decommission or status route yet.
- One live cursor exports a database. A new stream id waits until you
  retire the old cursor with `retire_export_cursor`, or with
  `SqliteRuntime::retire_write_ledger_cursor`. After a restore of the
  database to an earlier time, retire the cursor and start a new stream id.

## Plan the storage

No retention path deletes a ledger row, on either backend. A deleted row
leaves a gap that the verifier reports. So the table grows by one row for
each resolved tool step, and the rows of a purged run stay.

- Measure the size of a row on your own data. On Postgres, divide
  `pg_total_relation_size('harvest_write_ledger')` by the row count.
- Multiply it by the resolved tool steps that you expect for each day.
- An operator purge is not built yet. A manual `DELETE` of stamped rows
  shows as a `Gap` finding of the verifier. Before such a delete, retire
  the cursor and start a new stream id.

## Roll back

1. Keep the export on, and stop the write-path work: pause the agent
   workflows, or drain their task queues.
2. Wait until no row of `harvest_write_ledger` has `export_seq IS NULL`,
   and until `last_acked_seq` equals `last_assigned_seq` in
   `harvest_write_ledger_cursor`. Only a claim stamps a row, and a claim
   runs only while the export is on. So a removed export strands each
   unstamped row.
3. Turn the switch off.
4. Roll the processes back.
5. On Postgres, the `down.sql` then drops the three tables, each ledger
   row and each sealed key. Do not run it while a process of this release
   runs: its erasure writes to `harvest_write_ledger_keys`.

On SQLite the tables stay in the file. A binary of the previous release
does not read them.
