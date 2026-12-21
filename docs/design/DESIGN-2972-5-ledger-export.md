# Design — reversibility of agent writes, phase 5: write ledger export

This record is phase 5 of the
[write-reversibility design](DESIGN-2972.md), the hub.
[ADR 0023](../adr/0023-write-reversibility.md) records the decision. The hub
holds the shared model, the corrections, the conflicts and the phase index.
Where this record and the hub differ, the hub wins.

Tracking issue: #2972. This record read the facts below at commit `6c94681`.
The decisions of #3068 and #3069 read their facts at commit `04404deb`.

**Phase 5 adds no new `WorkflowEvent` variant and no writer of
`harvest_events`.** It needs its own Postgres migration and new SQLite tables
in `schema.rs` ([section 5.2](#52-storage)). That migration follows the
naming and lock rules of `CLAUDE.md`. Phase 5 ships on both backends with
full parity. The user decided this. It overrides the first plan of this
record, which made phase 5 Postgres-only. A run that does not opt in and
meets no fault records the same bytes as before.

---

## 1. Problem

The [hub problem](DESIGN-2972.md#01-problem) states the whole
problem. This phase covers the evidence of agent writes for an auditor. The
export must give that evidence without a second store of personal data.

## 2. Facts found before the plan

A short path such as `audit_chain.rs` is relative to
`crates/autumn-harvest/src/`. The migration path is relative to
`crates/autumn-harvest/`.

**Audit export**

- `audit_export` streams rows of `harvest_audit_log`, the audit trail of
  the management API, to an external sink
  (`crates/autumn-harvest/src/audit_export/mod.rs:1-31`).
- The `source` column of `harvest_audit_log` allows only `api`, `cli` and
  `ui`. The table has no column for kinds, classes, residue codes or
  digests (`migrations/20260506000000_harvest_audit_log/up.sql`).
- In the keyed chain, a missing row shows as a sequence gap, and a changed
  row shows as a hash break (`audit_chain.rs:24-27`).
- When this record was written, SQLite had no audit export. The SQLite
  plugin did not read the audit export options. The audit-export routes
  were `ROUTE_GAPS` of #2947. The SQLite plugin now runs the audit export.
  See the SQLite backend guide.
- `harvest_audit_log` is a hot table (online-migrations.md section 1).
- On SQLite a trigger refuses each `UPDATE` of `harvest_audit_log`
  (`autumn-harvest-sqlite/src/auth.rs:76-80`).
- `AuditBatch` carries `AuditExportRecord` only (`audit_export/sink.rs:64`,
  `:89-90`).
- The LLM cost ledger writes its rows in the completion transaction on both
  backends (`worker/finalize.rs:379`; SQLite `worker.rs:1530`).
- Issue #1272 showed that an opt-in export index on the audit table costs
  each insert. #1667 fixed it.
- The SQLite plugin refuses the agent with per-tenant files
  (`plugin/src/sqlite/mod.rs:518`).

**Class basis**

- `Basis::Probed { evidence }` is the only proof slot of the shared model
  (`crates/autumn-harvest-agent/src/reversibility/class.rs:82-86`).
- `Classified::new` sets the basis `Declared`, and `ground` never returns
  `Probed` (`crates/autumn-harvest-agent/src/reversibility/undo.rs:383-395`,
  `crates/autumn-harvest-agent/src/reversibility/builtin.rs:129-146`). So no
  code path produces it today.
- History records the basis in `ModelTurn.classes` and `ToolOutcome.class`
  (`crates/autumn-harvest-agent/src/types.rs:875-879`, `types.rs:1121-1127`).
- The engine canaries check the pipeline and the replay of new code, not
  the class of a tool (`crates/autumn-harvest/src/canary.rs:1-14`).

## 3. Options and decisions

The [hub options](DESIGN-2972.md#05-options-and-decisions)
record no option row for phase 5. The decisions of this phase are in
[section 5](#5-design). #3068 closed question 26 in
[section 5.2](#52-storage). #3069 dropped the proof fields in
[section 5.1](#51-write-ledger-export).

## 4. Reverse brainstorm

| # | Failure | Answer | Phase |
|---|---|---|---|
| R29 | An export becomes a second store of personal data. | The export carries keyed digests and codes, never payloads. Erasure destroys the per-execution digest key, so the live store and the root cannot reverse or recompute a digest. A copy from before the erasure keeps the sealed key until it expires ([section 5.3](#53-erasure)). | 5 |

The [hub index](DESIGN-2972.md#06-reverse-brainstorm-how-can-this-design-fail)
lists the records that own the other rows.

## 5. Design

### 5.1 Write ledger export

This export is not a Ledger profile of `docs/ledger/`. Those profiles cover
SQL. The export is opt-in. It is its own export stream, on both backends
(#3068). It reuses the sink transport, the signing, the backoff and the
keyed chain code of `audit_export`. A new `WriteLedgerSink` trait carries
`WriteLedgerRecord`. `AuditSink` does not change. The stream never chains
`harvest_events`, because both sanctioned writers rewrite `event_data`.

- The plan read the intent from `ActivityScheduled` and the outcome from a
  fold over appended events. As built (#3073), the write-path activity
  stages the entry from its request and its `ToolOutcome`, before the
  completion commit. The engine stores the entry in that commit. So the
  entry holds what the completion event records, and `occurred_at` is the
  worker clock at staging, not the time of the event.
- Each record is one resolved tool step. A compensation step holds refs and
  codes only, with no digest.
- A record carries keyed digests, kinds, classes, residue codes, the waiver
  kind and the kind of the recorded basis of each class. It carries no
  payload. The waiver kind stays unset until the activity input carries
  it. Issue #3142 tracks it.
- A record keeps a tool name only when the name resolves to a tool of the
  mandate that the harness knows. The model chooses the name, so an
  unknown name can hold personal data, and erasure does not reach it.
  The call id is the id that the provider server or the adapter mints.
- The shape follows an existing OCSF class with the `ai_operation` profile.
  Class, residue and waiver go in an extension.

**No `proven_at` and no `canary_id` (#3069).** The source plan deferred
proof by a production canary. No phase produces these fields, and no event
records them. A record holds only what history holds. In the engine, a canary
is the liveness canary (#796) or the replay canary (#512). Neither one
proves the class of a tool. The fence conformance kit runs in a test of the
app and records nothing at run time. A field that is always null adds a
column on each backend and a field to each chain link. A free-text id can
carry remote text, and erasure does not reach it. So the record drops both
fields on each backend.

The recorded `CallClass.basis` is the proof slot. The export carries the
basis kind as a code. It does not carry the `evidence` string of a `probed`
basis. That string has no run-time check yet. No code path produces
`probed` today, so a record carries `harness_verified`,
`capability_derived` or `declared`. The exported basis is the emitted
basis, after the vocab clamp of `turn::emit_class`. Both backends read the
same history, so both export the basis the same way. A later phase that
proves a class adds its own field. The canonical ledger encoding (#3074)
starts with a version tag, so that field does not change an old link.

**As built (#3071).** `autumn_harvest::write_ledger` holds the record. It
builds without the `db` feature, and both backends store its one shape.

- `WriteLedgerEntry` is one resolved step. Its step is `call`,
  `compensation`, `timeout` or `cancel`. Only a `call` step carries the
  input and output digests.
- A code is a `LedgerCode`: 1 to 64 bytes of `a-z`, `0-9`, `_`, `.`, `:`
  and `-`. A tool name and a call id are a `LedgerId`. Each checks itself
  on build and on decode.
- A list holds at most 16 entries. The agent mapping keeps the first 16
  and sets `truncated`. A tool code that fails the check records its kind
  with a `null` code.
- `WriteLedgerRecord` is an OCSF 1.10 `API Activity` event (class 6003,
  activity `Other`) with the `ai_operation` profile. Its extension
  `harvest_write_ledger` holds the entry and the `LedgerStamp`.
- Each top-level OCSF field is a projection of the extension.
  `WriteLedgerRecord::check` refuses a decoded record whose two halves
  differ. Each unset field serializes as `null`.
- The waiver field holds the waiver kind only, because history records no
  more. It stays `null` until the activity input carries the waiver of the
  model turn. Issue #3142 tracks it. The agent maps its
  types to codes in `reversibility/ledger.rs`.

### 5.2 Storage

`audit_export` streams `harvest_audit_log` only
([section 2](#2-facts-found-before-the-plan)). That table refuses a
`source` outside `api`, `cli` and `ui`, and it has no column for this
record. #3068 closed question 26: phase 5 adds three sibling tables on each
backend. It needs its own Postgres migration and new SQLite tables in
`crates/autumn-harvest-sqlite/src/schema.rs`. The SQLite tables apply on
each open, so an older file gains them.

**Tables (#3068).** The tables are `harvest_write_ledger`,
`harvest_write_ledger_keys` and `harvest_write_ledger_cursor`. Phase 5 does
not widen `harvest_audit_log`.

- The ledger is its own stream on each shard. It has its own cursor, its
  own dense seq and its own keyed chain.
- Issue #1272 is the reason. An opt-in export column or index on the hot
  audit table taxes every insert in every deployment. An empty sibling
  table costs nothing.
- The ledger columns hold codes, ids, times and 32-byte digests only. A
  `CHECK` refuses anything else. No column holds free-form JSON.
- The ledger table has 29 columns, the keys table 4 and the cursor 18. No
  existing table gets wider. The first plan said 27. The entry of #3071 needs
  26 columns and the stamp 3, so #3072 set 29, under the cap of 32.
- A trigger lets the claim stamp the seq and chain fields of an unstamped
  ledger row once. It refuses every other `UPDATE` of a ledger row.
- A trigger refuses every `UPDATE` of a key row. SQLite also refuses an
  `INSERT OR REPLACE` over a ledger row or a key row.
- No table has a foreign key to a hot table.

**As built (#3072).** Migration `20261214173135_harvest_write_ledger` and
the `write_ledger_ddl!` block of the SQLite `schema.rs` hold the same three
tables.

- `write_ledger::LedgerRow` maps an entry to its column values and back,
  once for both backends. A tag list is one text column: tags joined by a
  space, and a tag is `kind` or `kind=code`. Four booleans share a `flags`
  column.
- The key of a row is its activity attempt and its position in that
  attempt. A repeated insert of one attempt adds no row.
- Each store keeps the time in microseconds, the precision of a Postgres
  `timestamptz`.
- A destroyed key leaves a marker row with no key material, so no later
  insert adds a fresh key for the run. The marker is an `INSERT`, so the
  rule that no key row is updated still holds.
- The cursor never lowers its assigned seq or its epoch, and a cursor row
  is never deleted. Each backend has a trigger for this.
- Both stores have the functions `insert_entries`, `entries_of`,
  `insert_key`, `load_key` and `destroy_key`: `write_ledger::pg` in core and
  `write_ledger` in `autumn-harvest-sqlite`.

**Record crate (#3068).** Core owns the record and every shared
computation, so the logic lives once.

- `autumn_harvest::write_ledger` and `ledger_digest.rs` are pure modules.
  They build without the `db` feature.
- They hold the entry, the wire record, the canonical bytes, the HMAC, the
  key seal and the chain fold.
- The agent crate maps its types to code tokens in `reversibility/ledger.rs`.
  An exhaustive test covers every variant.
- Backend code only stores and claims: `write_ledger/pg.rs` in core, and
  `write_ledger.rs` in `autumn-harvest-sqlite`.

**Sink (#3068).** A new trait, `WriteLedgerSink`, carries a
`WriteLedgerBatch`. The batch holds `stream_id`, `shard`, `first_seq`,
`last_seq`, the `WriteLedgerRecord` slice, `body` and `headers`.

- `AuditSink` and `AuditBatch` do not change.
- The plugin's `ReqwestAuditSink` implements both traits.
- A receiver dedupes on `(stream_id, shard, seq)`. The first plan said
  `(stream_id, seq)`. #3074 added the shard, because each shard has its
  own seq.
- The build refuses a ledger webhook URL that equals the audit webhook URL.
- The chain fold uses a domain-parameterized `link`. The `canonical_record`
  tests pin the audit bytes, so the audit stream stays byte-identical.

**Key store (#3068).** Each execution gets a random 32-byte key from the OS
RNG. The key is never derived from execution data.

- The key is stored sealed:
  `key XOR HMAC(root, "harvest-write-ledger-seal-v1" || exec_id)`, with a
  `root_id`. The deployment root is held outside the database.
- So a database copy, a backup or a SQLite replica alone cannot test a
  guess against a digest.
- A digest is
  `HMAC(key, "harvest-write-ledger-digest-v1" || role || value)`. The value
  is canonical and length-prefixed.
- The domain tags separate the seal, the digest and the ledger chain from
  the audit chain HMAC.
- A key is never logged, never exported and never in `Debug` output.
  Digests compare in constant time.

**Insert point (#3068).** The engine writes a ledger row in the
activity-completion transaction, beside the LLM cost-ledger inserts, on both
backends.

- Postgres: `worker/finalize.rs:379`, `worker/local_activity.rs:233` and
  `context/activity/transaction.rs:315`.
- SQLite: `worker.rs:1530` and `worker.rs:2145` of `autumn-harvest-sqlite`.
- The four write-path activities stage an entry through
  `ctx.record_write(entry)`, only when `ctx.write_ledger_enabled()` is
  true. Replay never runs this path.
- A timeout or a cancel of a write-path activity appends a row with codes
  only. The engine matches the activity type against the names in
  `WriteLedgerConfig`. `ActivityInfo` does not change.
- The agent crate supplies the write-path activity names by default. The
  timeout and cancel transactions on both backends match on the activity
  type string. That row holds no digest, so it needs no key.
- Phase 5 adds no event, no `harvest_events` writer, no activity and no
  patch id.

**As built (#3073).** `write_ledger::WriteLedgerConfig` is the switch. It
holds the active root, the accepted earlier roots and the write-path
activity names.

- `HarvestBuilder::write_ledger` sets it on Postgres, and the
  `HandlerRegistry` gives it to each activity context.
  `SqliteRuntime::set_write_ledger` sets it on SQLite.
  `HarvestPlugin::write_ledger` sets it on the builder of the plugin, and
  the SQLite plugin passes that config to each runtime.
- `ActivityContext::write_ledger_entry` builds an entry of the attempt.
  `record_write` checks that it names the attempt and holds no digest, then
  stages it with the bytes to digest. Only a `call` step may pass bytes.
- The engine stores the staged entries in the completion transaction:
  `finalize.rs`, `local_activity.rs` and `transaction.rs` on Postgres, and
  `record_completion` and `append_local_events` on SQLite. Each calls
  `insert_staged` of its store. `plan_key` and `StagedWrites::into_entries`
  hold the key and digest logic once.
- The plugin adds no refusal for `sqlite_per_tenant`. Each tenant driver
  gets the config from the one registry, and each tenant file holds its own
  ledger tables and keys. So the switch works per tenant. The agent stays
  refused per tenant by its own check (#2947), which this phase does not
  change. This replaces the refusal that section "Switch" planned, because
  a new refusal would be a parity gap.
- A key under a root in neither list stays sealed. Its run records rows with
  no digest, so retiring a root shreds its keys.
- The agent stages through `reversibility::ledger::stage_call` and
  `stage_compensation`. The waiver field stays unset, because the activity
  input does not carry the waiver of the model turn.
- A row holds what history holds. Each reversibility mode writes a row when
  the switch is on. With reversibility off, history holds no outcome kind
  and no class, so those fields are `null` and the lists are empty.
- A call that ends in an unknown outcome and is then reconciled records two
  rows: one for the call and one for the reconcile. Each is one resolved
  step.

Each exit path of a write-path call has a decision:

| Path | Row |
|---|---|
| Completion, live or durable-op path | One row, in the completion transaction. |
| Transactional commit (`run_transactional`) | One row, in the commit of the activity. The worker completion then stores no second copy. |
| Local activity | One row, in the transaction of its completion event. |
| Reconcile | One `call` row for the reconcile attempt, with its outcome. |
| Compensation | One `compensation` row, with no digest and no key. |
| Failed attempt, retried or final | None. The call did not resolve in that attempt. |
| Lost lease or late completion after the run ended | None. The transaction rolls back with the refused completion. |
| Replay, fork and reset copy | None. They copy events and run no activity. A reset run that runs an activity again records its own row. |
| Timeout that retries | None for the timed-out attempt. The next attempt resolves the call. Its earlier start makes the outcome unknown, and its row records that. |
| Terminal timeout or cancel | None in #3073, on either backend, so the backends agree. The codes-only row of "Insert point" is still open. The Postgres timeout scanner and the cancel transaction hold no `WriteLedgerConfig`. A follow-up must give it to them and ship both backends at once. |

**Switch (#3068).** `HarvestBuilder::write_ledger(WriteLedgerConfig { .. })`
lives in core and is off by default.

- The chain key is required. With a sink set, the streamer runs too.
- The SQLite plugin reads the config into `SqliteParts`. An embedded app
  calls `SqliteRuntime::set_write_ledger`.
- The first plan refused `write_ledger` with `sqlite_per_tenant`. #3073
  dropped that refusal: see "As built (#3073)". No build refuses it.

**Claim and sequence (#3068).** Each backend stamps a dense seq under a
lock, so a seq never repeats and never leaves a hole.

- Postgres: a twin of `claim_shard_chained` takes the ledger cursor
  `FOR UPDATE`. It stamps `export_seq = last_assigned_seq + row_number()`,
  the ledger chain, then the epoch.
- The ledger chain uses the domains `harvest-write-ledger-chain-v1` and
  `harvest-write-ledger-checkpoint-v1`.
- Postgres applies after delivery, guarded on that epoch. The driver is
  `fire_due_write_ledger_exports`, in the same checker resident as the audit
  export.
- SQLite: the same stamp and fold run in one `BEGIN IMMEDIATE` writer turn
  on the driver task. Each file draws a random shard once, when it is
  created, and keeps it in `harvest_write_ledger_file`.
- SQLite delivery runs on a separate task, bounded by the lease. Apply is a
  second writer turn, guarded on the epoch.
- rusqlite 0.43 bundles a SQLite newer than 3.33. So `UPDATE ... FROM` with
  a window function works.
- The SQLite claim stays generic over a stream descriptor. So #2947 can add
  audit rows as a second stream later.

**SQLite audit rows (#3068).** The SQLite streamer does not export
`harvest_audit_log`. Issue #2947 owns that port. Ledger and audit rows
share no seq and no chain, so phase 5 closes no part of #2947.

**Parity (#3068).** Every phase 5 surface ships on both backends at once.
So `cargo xtask audit parity-gaps` passes with no new entry.

**Rollout (#3068).** Turn the switch on only after the whole fleet runs
phase 5. To roll back, keep the export on and stop the write-path work.
Wait until no row has `export_seq IS NULL`, and until
`last_acked_seq = last_assigned_seq`. Then turn the switch off and roll
back. A claim runs only while the export is on, so a removed export
strands each unstamped row.

**As built (#3074).** The stream ships on both backends.

- `write_ledger/chain.rs` holds the canonical bytes, the link, the
  checkpoint MAC, the anchor, the fold and the verifier once. The canonical
  bytes start with the tag `harvest-write-ledger-entry-v1`, then the stream
  id, the shard and the seq. They do not hold the index of the entry in its
  attempt, so a receiver recomputes a link from the record alone. An old
  link never changes: a new encoding gets a new tag.
- `audit_chain.rs` does not change its bytes. It exposes `keyed_mac` and
  the key list to the crate only. The pinned audit vector test still
  passes.
- `write_ledger/export.rs` holds `WriteLedgerSink`, `WriteLedgerBatch` and
  `WriteLedgerExport`. The export holds the sink, the signing secret and
  the chain key, so the Switch rule "the chain key is required" lives
  there. `WriteLedgerConfig::with_export` attaches it. `AuditSink` does not
  change.
- `write_ledger/export_pg.rs` claims, applies, releases, re-anchors and
  verifies on Postgres. The audit export checker runs the ledger pass after
  the audit pass, under the same fence. With no export it sends no query.
  `fire_due_write_ledger_exports` drives every shard of a process.
- A checkpoint that no key signed, or that lags the cursor, stops the
  stamp. The claim stamps nothing, because the table refuses a seq with no
  link. `reanchor_export_chain` starts a new chain after the stamped rows.
- `autumn_harvest_sqlite::write_ledger` has the twins, and
  `SqliteRuntime::export_write_ledger_once` runs one pass. The plugin runs a
  pump at the driver tick for the control file and for each fleet tenant
  file. The claim and the apply run on the driver, the delivery on the pump
  task.
- A receiver dedupes on `(stream_id, shard, seq)`. Each SQLite file has
  its own random shard and its own seq, so a file that a fleet creates again
  never repeats a key. Each fleet tenant file streams under its own stream
  id, `harvest_write_ledger:<key name>`. A tenant id over 36 bytes
  does not fit a code. That file records its rows, and the plugin logs an
  error and streams nothing from it. This replaces the refusal that the
  Switch section planned for `sqlite_per_tenant`.
- `try_build` refuses a ledger sink whose endpoint equals the audit webhook
  URL. The SQLite plugin has no audit webhook stream, so it needs no check.
- No redrive, decommission or status route for the ledger cursor ships
  yet. The audit cursor keeps its own.
- One live cursor exports a database. A ledger row names no shard. A
  cursor is created only when no other live cursor is there. On Postgres
  an advisory lock and READ COMMITTED serialize that check. On SQLite the
  write lock of the file does. Of two live cursors, as an operator insert
  can leave them, the one with the lower `(stream_id, shard_id)` exports,
  and the other defers with the refusal `SharedDatabase`. A new cursor
  starts after the stamped rows. `retire_export_cursor` and
  `SqliteRuntime::retire_write_ledger_cursor` hand a database to a new
  stream id.
- The plugin sends the backlog of a woken fleet tenant file before it
  closes the file. A file that closes with a backlog records a wake.
- No retention deletes a ledger row, on either backend. A deleted row is a
  gap that the verifier reports. The guide gives sizing guidance. An
  operator purge is not built yet.

**Migration rules.**

- The Postgres migration directory takes a second-precision prefix from
  `date -u +%Y%m%d%H%M%S` at the moment of creation.
- It alters no hot table. It sets `SET LOCAL lock_timeout = '5s'` first.
- Its indexes are plain builds on the tables that it creates.
- The ledger and keys tables join `HOT_TABLES` of `migration_lock_safety`.
  So a later migration bounds its locks on them.
- Each new statement gets a Ledger profile on each backend.

### 5.3 Erasure

Harvest cannot recall a delivered record, and the chain shows a deleted row
as a gap and a changed row as a break (`audit_chain.rs:24-27`). So erasure
never touches an exported record:

- Each digest is an HMAC under a per-execution key, never a plain SHA-256.
  A plain digest of an email address or an amount yields to a dictionary.
- The chain runs over the keyed digests.
- Erasure of the execution destroys its digest key. The chain still
  verifies. After that, the live store and the root cannot reverse or
  recompute a digest.
- A copy from before the erasure still holds the sealed key: a backup, a
  replica, a WAL frame or archive, a Postgres dead tuple before `VACUUM`,
  or a point-in-time restore. That copy and the root unseal the key. The
  guarantee holds once those copies expire or the root is retired. The
  SQLite delete runs with `secure_delete` on, so a freed page holds zeros.
- The key is random and stored sealed under a deployment root
  ([section 5.2](#52-storage)). Rotation does not re-seal a key, because a
  key row refuses every `UPDATE`.
- Rotation keeps the old roots in the accepted list. Retiring a root shreds
  every key sealed under it.
- Postgres erasure deletes the key row in `scrub_execution_node` and in the
  summary-only path (`erase_summary_only_node`). The child walk covers
  children on other shards.
- SQLite has no erase yet (#2945). `SqliteRuntime::destroy_write_ledger_key`
  deletes the key, and the later erase calls it.
- A retention purge or a demotion to a summary deletes the key with the run,
  on both backends. SQLite `RUN_TABLES` of `retention.rs` gains the keys
  table.
- A fleet delete removes the key with the file.
- A compensation step carries refs and codes only, with no digest. So a
  compensation run never creates a key. Erasure of the original run then
  leaves no live digest under another key.
- No ledger row changes.

**As built (#3075).** Each path in the list above ships on both backends.

- `erase.rs` calls `write_ledger::pg::destroy_key` in
  `scrub_execution_node` and in `erase_summary_only_node`. Each child runs
  through one of the two, on its own shard. So the same-shard cascade, the
  cross-shard child and each prior residence of a rebalanced run destroy
  their keys too.
- The destroy deletes the live key and adds the marker of #3072. Erasure
  holds no `WriteLedgerConfig`, so it cannot tell whether a run opted in. So
  each erased node gets the marker, a run with no key included. Retention
  deletes the marker with the run.
- A summary-only node with a live key and nothing else still counts as
  erased data. An id with no summary, no key and no other row still answers
  `NotFound`, and that rollback removes its marker.
- `EraseOutcome` gains no field. A new field would change the response
  contract of the erase route. The tests read the key row instead.
- `SqliteRuntime::destroy_write_ledger_key` wraps the store's
  `destroy_key`. It checks no run state, as the Postgres store call checks
  none. The later SQLite erase (#2945) calls it after its own gate.
- Postgres retention calls `write_ledger::pg::delete_keys_of_run` in
  `delete_candidate_execution`, so a purge and a demotion delete each key
  row of the run. SQLite `RUN_TABLES` holds `harvest_write_ledger_keys`.
- A fleet delete removes the tenant file and its sidecars, so it needs no
  new code.
- The tests are `write_ledger_export_db_tests/erasure.rs` and
  `write_ledger_export/erasure.rs`, one case set on each backend. The
  cross-shard case extends
  `erasing_a_parent_reaches_a_terminal_cross_shard_childs_payloads`. The
  retention cases are in `retention_summary_tests.rs` and the SQLite file.

## 6. Replay and upgrade

Phase 5 adds no new `WorkflowEvent` variant and no writer of
`harvest_events`. The two sanctioned rewriters stay the only ones
([hub section 2.4](DESIGN-2972.md#24-no-new-event-rewriter)).
The [hub patch table](DESIGN-2972.md#22-patch-ids) lists no
patch id for phase 5.

The [hub invariant notes](DESIGN-2972.md#3-invariant-notes)
name phase 5 in these rows:

- Postgres migration: phases 0 to 4 add none. Phase 5 needs one and its
  SQLite tables, under the naming and lock rules of
  [section 5.2](#52-storage).
- SQLite schema: phase 5 adds three tables and their guards through
  `schema.rs`.
- Diesel table width: phase 5 adds three `table!` declarations,
  `harvest_write_ledger`, `harvest_write_ledger_keys` and
  `harvest_write_ledger_cursor`. Each has 32 columns or fewer. No existing
  table gets wider.
- Ledger profiles: no Postgres query text changes before phase 5. Phase 5
  adds a profile for each new statement on each backend.
- Erasure: the export holds keyed digests whose key erasure destroys
  ([section 5.3](#53-erasure)).

## 7. Verus proof targets

Phase 5 has no Verus target. The
[hub Verus index](DESIGN-2972.md#4-verus-proof-targets)
lists the targets of the other phases.

## 8. Acceptance criteria

The source plan states no acceptance criterion for phase 5. This record
does not add one. The [hub acceptance criteria](DESIGN-2972.md#5-acceptance-criteria)
hold the two criteria that span every phase. The test row of
[section 9](#9-tests) is the gate of this phase.

## 9. Tests

| File | Case | Phase |
|---|---|---|
| `crates/autumn-harvest/tests/integration/write_ledger_export_db_tests.rs` (new, registered with `ci_run_coverage`) | The export carries no payload and no plain digest. The keyed chain verifies after erasure. The old digests no longer match any recomputation. | 5 |
| `crates/autumn-harvest-sqlite/tests/integration/write_ledger_export.rs` (new, a module of the one SQLite test binary) | The same cases on SQLite. The key-destroy API stands in for erasure until #2945. | 5 |
| A conformance scenario (new) | The exported code fields match across the two backends. | 5 |
| `crates/autumn-harvest-agent/tests/agent_reversibility_postgres.rs` and `crates/autumn-harvest-agent/tests/agent_reversibility.rs` (#3076) | The end-to-end case: an opted-in agent calls a tool, the export streams its rows, erasure destroys the key, and the chain still verifies. | 5 |

Both backend files also hold these cases:

- `no_opt_in_writes_no_ledger_row`;
- `erasure_destroys_the_digest_key`;
- `a_destroyed_key_is_never_recreated`;
- `a_stamped_ledger_row_refuses_update`;
- `the_audit_stream_is_unchanged_with_the_ledger_on`;
- `a_timed_out_write_records_a_code_only_row`;
- `a_compensation_step_creates_no_key`.

## 10. Gate and what it ships

- Ships: the opt-in export of [section 5](#5-design), on both backends.
- Ships: its Postgres migration, its SQLite tables and the Ledger profiles
  of both, under the rules of [section 5.2](#52-storage).
- Gate: the phase 5 row of [section 9](#9-tests).
- Risk retired: auditable evidence with no second store of personal data.
- Ships: the operator docs (#3077). The write ledger section of
  `docs/audit-export.md` states the switch, the fields, the OCSF shape, the
  keyed digests, the erasure rule and the chain field order. It says that
  the export is not a Ledger profile. `docs/sqlite-backend.md`,
  `docs/sqlite-plugin.md`, section 29 of `docs/agent-adapter.md` and
  `docs/upgrading/agent-write-ledger.md` cover each backend.
  `audit_export_docs.rs` guards the section against the code.
- #3077 also adds `HarvestSqlite::destroy_write_ledger_key`. Before it, an
  app under `HarvestPlugin` on SQLite could not reach the key destroy of
  #3075.

Phase 5 also passes the audits of the
[hub phased plan](DESIGN-2972.md#61-audits-every-phase-passes).

**Gate walk (#3076).** Each case of [section 9](#9-tests) has a row here for
each backend. The conformance case has one row for both.
`crates/autumn-harvest-agent/tests/reversibility_docs.rs` checks that each
case has its rows and that each named test exists in its file. A row that
names no test is open. The hub marks phase 5 landed only when no row is
open.

| Case | Backend | Tests | File |
|---|---|---|---|
| The end-to-end case: opt in, call, export, erase, verify. | Postgres | `an_opted_in_tool_call_exports_and_survives_erasure_end_to_end` | `crates/autumn-harvest-agent/tests/agent_reversibility_postgres.rs` |
| The end-to-end case: opt in, call, export, erase, verify. | SQLite | `an_opted_in_tool_call_exports_and_survives_erasure_end_to_end` | `crates/autumn-harvest-agent/tests/agent_reversibility.rs` |
| The export carries no payload and no plain digest. | Postgres | `the_export_carries_no_payload_and_no_plain_digest` | `crates/autumn-harvest/tests/integration/write_ledger_export_db_tests/stream.rs` |
| The export carries no payload and no plain digest. | SQLite | `the_export_carries_no_payload_and_no_plain_digest` | `crates/autumn-harvest-sqlite/tests/integration/write_ledger_export/stream.rs` |
| The keyed chain verifies after erasure. | Postgres | `the_keyed_chain_verifies_after_erasure` | `crates/autumn-harvest/tests/integration/write_ledger_export_db_tests/erasure.rs` |
| The keyed chain verifies after erasure. | SQLite | `the_keyed_chain_verifies_after_erasure` | `crates/autumn-harvest-sqlite/tests/integration/write_ledger_export/erasure.rs` |
| The old digests no longer match any recomputation. | Postgres | `old_digests_match_no_recomputation_after_erasure` | `crates/autumn-harvest/tests/integration/write_ledger_export_db_tests/erasure.rs` |
| The old digests no longer match any recomputation. | SQLite | `old_digests_match_no_recomputation_after_erasure` | `crates/autumn-harvest-sqlite/tests/integration/write_ledger_export/erasure.rs` |
| The exported code fields match across the two backends. | Both | none: no conformance scenario exists yet (issue #3143) | none |
| `no_opt_in_writes_no_ledger_row` | Postgres | `no_opt_in_writes_no_ledger_row` | `crates/autumn-harvest/tests/integration/write_ledger_export_db_tests.rs` |
| `no_opt_in_writes_no_ledger_row` | SQLite | `no_opt_in_writes_no_ledger_row` | `crates/autumn-harvest-sqlite/tests/integration/write_ledger_export.rs` |
| `erasure_destroys_the_digest_key` | Postgres | `erasure_destroys_the_digest_key` | `crates/autumn-harvest/tests/integration/write_ledger_export_db_tests/erasure.rs` |
| `erasure_destroys_the_digest_key` | SQLite | `erasure_destroys_the_digest_key` | `crates/autumn-harvest-sqlite/tests/integration/write_ledger_export/erasure.rs` |
| `a_destroyed_key_is_never_recreated` | Postgres | `a_destroyed_key_is_never_recreated` | `crates/autumn-harvest/tests/integration/write_ledger_export_db_tests.rs` |
| `a_destroyed_key_is_never_recreated` | SQLite | `a_destroyed_key_is_never_recreated` | `crates/autumn-harvest-sqlite/tests/integration/write_ledger_export.rs` |
| `a_stamped_ledger_row_refuses_update` | Postgres | `a_stamped_ledger_row_refuses_update` | `crates/autumn-harvest/tests/integration/write_ledger_export_db_tests.rs` |
| `a_stamped_ledger_row_refuses_update` | SQLite | `a_stamped_ledger_row_refuses_update` | `crates/autumn-harvest-sqlite/tests/integration/write_ledger_export.rs` |
| `the_audit_stream_is_unchanged_with_the_ledger_on` | Postgres | `the_audit_stream_is_unchanged_with_the_ledger_on` | `crates/autumn-harvest/tests/integration/write_ledger_export_db_tests/stream.rs` |
| `the_audit_stream_is_unchanged_with_the_ledger_on` | SQLite | none: this backend has no audit stream until #2947, and no test checks that the ledger leaves the audit log table as it is | none |
| `a_timed_out_write_records_a_code_only_row` | Postgres | none: the terminal timeout and cancel paths write no row yet (the exit-path table of [section 5.2](#52-storage)) | none |
| `a_timed_out_write_records_a_code_only_row` | SQLite | none: the terminal timeout and cancel paths write no row yet (the exit-path table of [section 5.2](#52-storage)) | none |
| `a_compensation_step_creates_no_key` | Postgres | `a_compensation_step_creates_no_key` | `crates/autumn-harvest/tests/integration/write_ledger_export_db_tests.rs` |
| `a_compensation_step_creates_no_key` | SQLite | `a_compensation_step_creates_no_key` | `crates/autumn-harvest-sqlite/tests/integration/write_ledger_export.rs` |

**Gate status (#3076).** The gate is open. Four rows above are open, for
three items:

- The codes-only row of a terminal timeout or cancel is not built on
  either backend. The Postgres timeout scanner and cancel transaction hold
  no `WriteLedgerConfig`. Issue #3142 tracks it.
- No conformance scenario compares the exported code fields of the two
  backends. Issue #3143 tracks it.
- No `SQLite` test checks that the ledger leaves the audit rows of
  `harvest_audit_log` as they are. Issue #3143 tracks it.

Each other row passes on both backends. The end-to-end case runs the real
agent loop on each backend. On Postgres the export resident of the worker
streams the rows, and erasure destroys the key. On `SQLite` the runtime
exports the rows, and `SqliteRuntime::destroy_write_ledger_key` stands in
for erasure until #2945. The audits of the
[hub phased plan](DESIGN-2972.md#61-audits-every-phase-passes) pass.

## 11. Open questions

The hub keeps the numbers of the open questions. This record owns this one.

**26.** Closed by #3068. Phase 5 adds sibling tables with their own stream
on both backends ([section 5.2](#52-storage)).

#3069 had no number. It drops `proven_at` and `canary_id`
([section 5.1](#51-write-ledger-export)).
