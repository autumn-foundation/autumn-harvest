## Phase 5 — the write ledger tables and stores on both backends (issue #3072)

Part of epic #2972, phase 5 (write ledger export). The write ledger gets its
own tables on Postgres and on SQLite, with the same columns, rules and
guards. Nothing writes a row yet, so a run records the same bytes as before.

- Postgres migration `20261214173135_harvest_write_ledger` adds three new
  tables: `harvest_write_ledger` (29 columns), `harvest_write_ledger_keys`
  (4) and `harvest_write_ledger_cursor` (18). It changes no existing table
  and locks none. `down.sql` drops the three tables and their functions.
- SQLite `schema.rs` adds the same three tables, their indexes and their
  guards on each open, so an older file gains them.
- A ledger row holds codes, ids, times and keyed 32-byte digests only. Each
  check refuses free text and JSON, a digest on a step other than `call`,
  and a partial call reference, unknown outcome, class or stamp.
- A trigger lets the claim stamp the seq and the two chain links of an
  unstamped row once. It refuses every other `UPDATE`. A unique index keeps
  each seq on one row.
- A key row never changes. Destroying a key deletes it and leaves a marker
  with no key material, so no later insert adds a fresh key for the run.
- The cursor never lowers its assigned seq or its claim epoch, and a
  cursor row is never deleted.
- SQLite also refuses `INSERT OR REPLACE` over a stored ledger, key or
  cursor row.
- `autumn_harvest::write_ledger::LedgerRow` maps an entry to its column
  values and back, once for both backends. `StoredLedgerEntry`,
  `LedgerExport` and `StoredLedgerKey` are the read forms.
- The stores have the same functions on both backends: `insert_entries`,
  `entries_of`, `insert_key`, `load_key` and `destroy_key`, in
  `autumn_harvest::write_ledger::pg` and
  `autumn_harvest_sqlite::write_ledger`. Each checks its input before any
  SQL, so a refused batch writes no row.
- Each store keeps microseconds. A finer time loses its sub-microsecond part
  on each backend alike.
- New error variants: `WriteLedgerError::Row` names the broken rule, and
  `SqliteError::WriteLedger` carries it on SQLite.

No event, no `harvest_events` writer, no patch id.

Tests: `write_ledger_export_db_tests` (Postgres) and `write_ledger_export`
(SQLite) hold the same cases, among them
`a_ledger_record_round_trips_through_the_store` and
`a_stamped_ledger_row_refuses_update`. `write_ledger::row_tests` covers the
column mapping.
