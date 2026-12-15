## Phase 5 — the write ledger record and its OCSF shape (issue #3071)

Part of epic #2972, phase 5 (write ledger export). The new pure module
`autumn_harvest::write_ledger` defines one record shape for both backends.
It builds without the `db` feature. The Postgres store and the SQLite store
both keep a `WriteLedgerEntry`, so each backend stores and exports the same
fields.

- `WriteLedgerEntry` is one resolved tool step. It holds codes, ids, times
  and keyed digests only, never a payload or a plain hash of a value (R29).
  Its fields: execution, activity id and type, attempt, step (`call`,
  `compensation`, `timeout` or `cancel`), time, call ref, tool, outcome
  code, unknown-outcome facts, class, residue tags, irreversible-effect
  tags, violation codes, waiver kind, compensation status, input and output
  digests, and `truncated`.
- Only a `call` step carries a digest. `WriteLedgerEntry::check` refuses a
  digest on a compensation, timeout or cancel step.
- `LedgerCode` and `LedgerId` check their length and charset when built and
  when decoded. The charsets hold no space, quote or `@`. `LedgerTags` and
  `LedgerCodes` hold at most 16 entries.
- A class carries the kind of its recorded basis only. The record has no
  `proven_at` and no `canary_id` (issue #3069).
- `WriteLedgerRecord` is the exported form: an OCSF 1.10 `API Activity`
  event (class 6003, activity `Other`) with the `ai_operation` profile.
  Class, residue and waiver sit in the `harvest_write_ledger` extension,
  beside the `LedgerStamp` (stream id, shard, seq and chain links). Each
  unset field serializes as `null`. `WriteLedgerRecord::check` refuses a
  decoded record whose OCSF fields disagree with its extension.
- `LedgerDigest` now serializes as 64 lowercase hex characters, and
  `LedgerDigest::from_hex` reads that form only.
- The agent crate maps its types to codes in
  `autumn_harvest_agent::reversibility::ledger`. Each code equals the serde
  wire name, and an exhaustive test covers every variant. A tool code that
  fails the check maps to `None`, and its kind still records.

No event, no migration, no SQL, no patch id. The audit export record and its
bytes do not change. No caller writes a record yet, so a run records the
same bytes as before.

Tests: 15 unit tests in `write_ledger::tests`, among them
`a_ledger_record_serializes_with_no_payload_field` and
`unset_fields_serialize_as_null`. 6 mapping tests in
`reversibility::ledger_tests`.
