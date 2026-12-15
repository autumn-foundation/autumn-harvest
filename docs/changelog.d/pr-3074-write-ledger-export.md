## Phase 5 — the write ledger streams through the export under a keyed chain (issue #3074)

Part of epic #2972, phase 5 (write ledger export). With an export in the
opt-in switch, the write ledger rows stream to a sink under their own dense
seq and their own keyed chain, on both backends. The switch and the export
are off by default. A run that does not opt in sends no ledger SQL and
records the same bytes as before.

- `WriteLedgerExport::new(sink, signing_secret, chain_key)` and
  `WriteLedgerConfig::with_export` turn the stream on. `WriteLedgerSink` is
  a new trait with a `WriteLedgerBatch`. `AuditSink` and `AuditBatch` do not
  change. The plugin's `ReqwestAuditSink` implements both traits.
  `try_build` refuses a ledger sink whose endpoint equals the audit webhook
  URL.
- The claim stamps each unstamped row once with a dense seq and a link, in
  one transaction under the cursor lock. Delivery runs with no lock, bounded
  by the lease. The apply is guarded on the claim epoch. A receiver dedupes
  on `(stream, shard, seq)`. A retry sends the same bytes.
- A link is `HMAC-SHA256(chain_key, "harvest-write-ledger-chain-v1" ||
  chain_prev || canonical(record))`. The canonical bytes start with the tag
  `harvest-write-ledger-entry-v1` and bind the stream, the shard and the
  seq. They hold keyed digests and codes only: no payload and no plain
  SHA-256. The chain never covers `harvest_events`. The audit chain bytes do
  not change.
- The cursor keeps a checkpoint under a MAC with its own domain. A claim
  extends only a checkpoint that a configured key signed. Otherwise it stamps
  nothing until `reanchor_export_chain` starts a new chain. A key rotation
  keeps each old link.
- `verify_export_chain` reports a gap, a changed row, a broken link, a moved
  head and a restored older chain, on both stores.
- Postgres: the audit export checker of each shard runs the ledger pass after
  the audit pass, under the same fence. `fire_due_write_ledger_exports`
  drives every shard of a process.
- SQLite: `SqliteRuntime::export_write_ledger_once` runs one pass, and
  `verify_write_ledger_chain` checks the chain. The plugin runs a pump at the
  driver tick. The claim and the apply run on the driver, and the delivery on
  its own task. Each fleet tenant file streams under its own stream id,
  `harvest_write_ledger:<key name>`. A tenant id over 36 bytes does not fit
  one, so that file is not streamed, and the plugin logs an error.
- One live cursor exports a database, because a ledger row names no shard.
  A cursor is created only when no other live cursor is there. An advisory
  lock serializes that check on Postgres. Of two live cursors, the lower `(stream_id, shard_id)` exports and the
  other defers with `SharedDatabase`. A new cursor starts after the stamped
  rows, so it never sends a row again. `retire_export_cursor` and
  `SqliteRuntime::retire_write_ledger_cursor` hand a database to a new
  stream id.
- Each SQLite file draws a random shard once, when it is created, and keeps
  it in the new append-only table `harvest_write_ledger_file`. A fleet file
  that is deleted and created again never repeats a record key.
- The plugin sends the backlog of a woken fleet tenant file before it closes
  the file. A file that closes with a backlog records a wake.
- The Postgres pass stops at once on shutdown, and a hung apply releases
  its connection after the ack bound.
- No retention deletes a ledger row, on either backend. The guide gives
  sizing guidance. An operator purge is not built yet.
- No new event, no writer of `harvest_events`, no migration and no patch id.

Tests: `the_export_carries_no_payload_and_no_plain_digest` on both backends
and as a pure test; the dense seq and a receiver that recomputes each link;
a deleted row as a gap; a changed row as a break; an old chain that keeps its
links and verifies after a key rotation; a failed delivery that resends the
same bytes; a bad checkpoint that stops the stamp until a re-anchor; the
audit stream unchanged with the ledger on; a worker that streams through the
checker; the plugin pump; two fleet tenants that each stream seq 1 under
their own stream id; and the build refusal of a shared URL.
