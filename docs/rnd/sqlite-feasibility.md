# SQLite edge/local-first harvest — storage-trait feasibility report (issue #966)

> **Status: retrospective.** This report was written *after* the spike ran and
> after its recommendation was executed. That is unusual and worth stating in
> the first paragraph rather than burying: the spike (PR #1066) and its
> productization (`autumn-harvest-sqlite`, issue #1068, Phase 5.0) both landed
> before the written deliverable this issue asked for. The report is therefore
> a **decision record backed by shipped evidence** rather than an estimate
> made in advance of one. Where a forward-looking spike report would have said
> "we estimate X", this one says "X, measured" — which makes it more useful,
> not less, but the reader should know the arrow of time.
>
> Nothing here re-opens the decision. It exists so that (i) the coupling
> inventory is written down and **kept honest by CI**, (ii) the road not taken
> — a `StorageBackend` trait inside core — is costed so nobody re-litigates it
> from scratch, and (iii) the hub-sync question is scoped before someone builds
> it by accident.

**Audit date:** 2026-08-12. **Audited revision:** `195a663`.

The inventory in this document is not hand-maintained trivia. It is
re-derived from `crates/autumn-harvest/src/*.rs` on every CI run by
`crates/autumn-harvest/tests/integration/sqlite_feasibility_docs.rs`, which fails the
build if a module becomes Postgres-coupled without being added here, if a row
here names a module that no longer exists, if a row is left unclassified, or
if a ratio the prose states stops holding against a live grep.

The report quotes ratios, not live counts. A count such as "68 of 137 core
modules" changed with almost every feature PR, so every open PR edited the
same lines and conflicted with the others. The guard prints the live counts:

```sh
cargo test -p autumn-harvest --no-default-features --features testing \
  --test integration sqlite_feasibility_docs::live_figures_support_the_prose -- --nocapture
```

---

## Decision summary

**Go — as a separate companion crate, not as a `StorageBackend` trait in core.**

| Question | Answer |
|---|---|
| Is harvest's determinism core backend-portable? | **Yes, already.** It consumes plain values (`ExecutionId`, `Vec<WorkflowEvent>`, a handler `fn`, JSON) — no connection, no trait object. |
| Is harvest's *coordination* layer backend-portable? | **No.** Multi-worker claim, push notification, and cross-connection locking are the three load-bearing Postgres features, and SQLite substitutes them only by dropping capability. |
| Did the prototype work? | **Yes — 4/4 durability scenarios**, plus cross-backend replay. Now productized. |
| Should core grow a `StorageBackend` trait? | **No.** Buildable, but costed below at a scale the benefit does not justify — more than a quarter of the coupled modules are portable only by dropping a capability or reimplementing wholesale, for a use case that does not share the Postgres concurrency model. |
| What shipped instead? | `autumn-harvest-sqlite` — reuses the determinism core wholesale, reimplements persistence only. |

The one-sentence version: **the valuable half of harvest is already portable
and the coupled half should not be abstracted, so the correct seam is a
separate crate that reuses the core and rewrites persistence — which is what
was built.**

---

## Coupling mechanisms

Ten distinct Postgres-coupled mechanisms appear in core. The guard above
prints how many modules use each one:

| Mechanism | Portable? |
|---|---|
| `diesel` query layer | Query construction is mechanical; the *type* layer is not. |
| `skip-locked` claim (`FOR UPDATE SKIP LOCKED`) | Only by dropping multi-worker concurrency. |
| `row-lock` blocking row lock (Diesel `.for_update()`) | Subsumed by the single write lock. |
| `interval-sql` (`INTERVAL '…'`, `make_interval()`) | Yes — integer epoch milliseconds. |
| `raw-sql` — reaches for Diesel's raw-SQL escape hatch (`sql::<…>`, `sql_query`) | Case by case — the SQL must be read, not inferred from the ORM. |
| `raw-pg-sql` — *identified* Postgres-only syntax within that SQL (JSONB `#>>`/`@>`, `::TYPE` casts in either case, `EXTRACT(EPOCH …)`, `JOIN LATERAL`, `~` regex) | Mostly — but each is a hand rewrite, and `~` has no SQLite equivalent at all. |
| `advisory-lock` (`pg_advisory_*` / `pg_try_advisory_*`) | Subsumed by the single write lock. |
| `to_regclass` table-existence probes | Yes — `sqlite_master` lookup. |
| `listen/notify` push wakeups | Partly — the plugin polls `PRAGMA data_version` of its control database every 25 ms and wakes on each commit (issue #2948). The tick stays the floor. |
| `gen_random_uuid` server-side ids | Yes — mint application-side. |

**Every migration** — well over a hundred — is also written in Postgres DDL
(`JSONB`, `TIMESTAMPTZ`, `INTERVAL`, `UUID`, partial indexes,
`gen_random_uuid()` defaults), and none applies to SQLite. The SQLite crate does not translate them; it declares
its own schema.

**About half of the core modules** exhibit at least one mechanism. That ratio
is the headline finding, and it cuts *both* ways: the
determinism core really is clean, and the persistence layer really is
saturated.

### Two of these rows are different in kind — read them differently

`raw-sql` is a **closed** rule and `raw-pg-sql` is an **open** one, and the
distinction matters more than either count.

`raw-pg-sql` enumerates Postgres-only syntax. An enumeration cannot be
complete: four review rounds of this document each found another construct the
list had missed — first the blocking row lock, then JSONB `#>>`/`LATERAL`/`~`,
then JSONB `@>`/`||` and `NOW()`, then every *lowercase* spelling of the casts
the list already named. Each miss silently understated the port, always in the
same direction. **Treat that count as a lower bound.**

`raw-sql` instead detects the *escape hatch* — any module reaching for
`sql::<…>` or `sql_query`. It cannot miss a construct, because it does not
enumerate constructs. It is a weaker claim (raw SQL may be portable ANSI), so
it is not evidence of coupling by itself. What it does establish is that such a
module's portability **cannot be read off its Diesel usage** — which is exactly
what class (a) asserts. CI enforces the consequence: a module using raw SQL may
never be classified (a).

The fourth round is the sharpest evidence that this split is the right one. It
more than doubled `raw-pg-sql`, 8 modules → 18. **Not one classification
changed**, because the closed rule had already caught all eighteen: every one
was already (b) or (c) on the strength of hand-written SQL alone. The open rule
kept being wrong about *how much*; the closed rule was never wrong about *which
class* — which is the only thing a reader makes a decision on.

That has held every time since. The live count has grown past that round's 18
as new Postgres-only syntax lands; each module
the open rule newly catches has so far already been (b) or (c). The counts move;
the classifications do not.

That most coupled modules hand-write SQL is therefore more
decision-relevant than any dialect tally. It is the volume of query text
a second backend must re-author by hand, and it is knowable exactly.

Two of the four misses are worth separating out, because they were **not**
new constructs and were not open-ended. `pg_advisory` does not substring-match
`pg_try_advisory_xact_lock` (`try_` is infixed), and the cast list named only
UPPERCASE type spellings. Both were the *same* mechanism written with too
narrow a token — a bounded dimension, closable exactly, and now closed: the
advisory pair `pg_advisory`/`pg_try_advisory` covers all ten of Postgres's
advisory-lock functions exhaustively, and casts are matched on cast *position*
(`'::`, `)::`) rather than by enumerating type names. When a rule can be
closed, close it; the open list is the residue that genuinely cannot be.

### The finding a SQL-only grep would have missed

Two modules — `store` and `concurrency` — reference `SKIP LOCKED` **only in
comments**. They issue no such SQL; they *rely on the invariant that someone
else does*. `concurrency`'s per-key limit is enforced "across the whole fleet"
precisely because the claim query serialises it, and `store` skips a TOCTOU
guard because "tasks are serialised per-execution by SKIP LOCKED".

(A third comment-only consumer, `error`'s `SuspendedClaimAmbiguous`, joined
this list after the audited revision above — issue #1182 — for the identical
reason: the variant exists only to represent an ambiguity a `SKIP LOCKED`
probe can produce, and would have no reason to exist under a single-writer
engine that produces no such ambiguity. See the inventory row below; the
count in *Coupling mechanisms* above is kept current by CI, not this prose.)

This is the single most important structural result in the audit. A
`StorageBackend` trait derived mechanically from SQL call sites would have
abstracted the *writers* of that invariant and silently orphaned its
*consumers*, which would compile, pass unit tests, and be wrong under
concurrency. Coupling in harvest is not only syntactic, and that is why the
classification below is a human judgement rather than a generated table.

---

## Postgres-coupling inventory

Classification rule:

- **(a) trivially trait-able** — plain query/CRUD through Diesel with no
  Postgres-specific semantics. A trait method signature falls straight out.
- **(b) needs a semantic substitute** — uses a Postgres-specific mechanism for
  which SQLite has a *semantically equivalent* replacement.
- **(c) fundamentally Postgres-shaped** — "porting" it means either **dropping
  a capability** or **reimplementing the module wholesale**. Not a translation.

| Module | Coupling | Class | Substitute on SQLite / note |
|---|---|---|---|
| `activity_defaults` | advisory-lock, diesel, raw-pg-sql, raw-sql, row-lock, skip-locked | (b) | Operator overrides of the defaults of an activity type. Keyed reads, an upsert and a delete under `FOR UPDATE`. A per-activity `pg_advisory_xact_lock` serializes changes, which the single write lock subsumes. The cap pass updates the live task rows in batches with `FOR UPDATE SKIP LOCKED`. A single writer holds no competing row lock, so a plain batched update replaces it. No interval arithmetic. The SQLite runtime honors `max_concurrent` with a claim-time count of `RUNNING` rows. Its control file stores the overrides with the shared rules, and each schedule applies them, the cap included. A batched update sets the cap of the live task rows. The plugin serves the override routes. |
| `activity_pause` | diesel, raw-sql | (b) | Claim-time gate on one activity type. The snapshot-window re-check and the two-pass resume credit exist only for READ COMMITTED; a single writer subsumes both. The SQLite runtime ports it with a claim gate and a one-pass resume credit. The SQLite plugin serves its routes. |
| `activity_progress` | listen/notify | (c) | Live chunks from inside an activity (issue #2268). The Postgres sink sends them with `pg_notify` on the progress channel of the run. SQLite has no LISTEN/NOTIFY, so its runtime gives each attempt the `ProgressSink` of the runtime. The plugin sink feeds an in-process hub. A local activity gets no sink on either backend. Nothing is stored, so replay loses nothing. |
| `admission_gate` | diesel, advisory-lock, raw-sql | (b) | Advisory lock subsumed by the single write lock. The SQLite runtime ports it in `runtime/admission/gate.rs`. An `IMMEDIATE` transaction counts and adds a gate, and each start producer reads the gates in its start transaction, with no cache. The SQLite plugin serves its routes. |
| `agent_policy_log` | advisory-lock, diesel, raw-pg-sql, raw-sql | (b) | The operator policies of agent kinds (issue #2439). A write takes an advisory lock, locks the row `FOR UPDATE`, upserts it and inserts an audit row, in one `READ COMMITTED` transaction; the single write lock subsumes both locks. `::jsonb` casts become `TEXT`. Shipped in `crates/autumn-harvest-sqlite/src/agent_policy_log.rs` with an `IMMEDIATE` transaction. |
| `agent_store` | diesel, interval-sql, raw-sql, skip-locked | (b) | The durable agent stores. A document write is a compare-and-swap on a version column, one statement each. A transcript put inserts a window and prunes old ones; the expired prune takes `FOR UPDATE SKIP LOCKED`, which the single write lock subsumes. `make_interval` becomes a cutoff in epoch milliseconds. Shipped in `crates/autumn-harvest-sqlite/src/agent_store.rs` with an `IMMEDIATE` transaction for the put. |
| `append_only` | diesel, raw-sql | (b) | The database guard on append-only `harvest_events` (issue #1817). The guard itself is a `BEFORE UPDATE` trigger in a migration. This module only sets and clears a transaction-local setting with `set_config`, which SQLite does not have. SQLite has `BEFORE UPDATE` triggers and `RAISE(ABORT)`, so the guard ports. The SQLite sanction is a row of `harvest_event_rewrite_sanction` that the writer adds and deletes inside its write transaction. That is a rewrite of one mechanism, not a lost capability, hence (b). The test-only `with_guard_off` uses `session_replication_role`, which has no SQLite equivalent and would not need one. |
| `audit` | diesel, raw-sql | (b) | Append-only row writes, plus one hand-written statement: the retention purge carries a `NOT EXISTS` guard against `harvest_audit_export_cursor` so a sweep can never delete an audit record the exporter has not yet shipped (#953). Written as one statement deliberately -- a read-then-delete pair would widen the window in which a concurrent redrive lowers the cursor between the two. Plain DML with nothing Postgres-specific in it, so the substitute is a direct transcription; it is (b) rather than (a) only because the SQL is hand-written and must be read rather than inferred from the ORM. The SQLite token and audit store ports the purge with the same guard as one `DELETE ... RETURNING`. |
| `audit_chain` | diesel, raw-sql, row-lock | (b) | Keyed hash chain over exported audit rows (issue #1838). The links are computed in Rust. The stamp writes them with one `UPDATE ... FROM unnest(...)`; SQLite has no array binds, so it becomes a loop of single-row updates inside the same write transaction. The verifier reads plain pages ordered by `export_seq`. The re-anchor takes `FOR UPDATE` on the cursor row; the single write lock subsumes it. The SQLite store ports it with the shared `AuditChainFold`. |
| `audit_export` | advisory-lock, diesel, raw-pg-sql, raw-sql, row-lock, to_regclass | (b) | Off-box audit export (#953). `SELECT ... FOR UPDATE` on the per-shard cursor row serializes exporters (`row-lock`); a single writer subsumes it. The lazy claim-scan index build (#1667) takes a session advisory lock so two exporters never drop each other's build (`advisory-lock`), subsumed by the single write lock. It also probes `to_regclass` for the audit table and its index, a `sqlite_master` lookup. SQLite has no concurrent index build, so the build becomes a plain `CREATE INDEX`. The sequence-assignment statement uses a `row_number() OVER (ORDER BY ...)` window in an `UPDATE ... FROM` CTE -- SQLite has window functions (3.25+) but not `UPDATE ... FROM` before 3.33, so it needs a correlated-subquery rewrite. The SQLite store ports it: one `BEGIN IMMEDIATE` turn stamps each row in a loop, and the plugin serves the four routes. |
| `backup_verify` | diesel, interval-sql, raw-pg-sql, raw-sql | (b) | Read-only post-restore probes (issue #943). Every statement is a `SELECT`, but the reused scanner predicates carry `NOW() - ($1 * INTERVAL '1 second')` interval arithmetic — rewrite against integer epoch ms, as `build_routing` does. `COUNT(*) OVER ()` already works (SQLite window functions, 3.25+). |
| `batch` | diesel, raw-pg-sql, raw-sql | (b) | JSONB `\|\|` concatenation and `search_attrs @> $jsonb` containment. SQLite JSON1 has neither — rewrite with `json_patch`/`json_extract`. |
| `build_routing` | advisory-lock, diesel, interval-sql, raw-pg-sql, raw-sql | (b) | Integer epoch ms for the interval arithmetic. The stored ramp id (#1814) hashes with `sha256`, `convert_to` and `::uuid` casts. A port computes it in Rust with `ramp_generation_id`, which gives the same value. The ramp writers and the guard's abort tombstones share a per-queue `pg_advisory_xact_lock`, which the single write lock subsumes. The SQLite store ports the policies, the ramps, the compat pairs and the claim filter, and the plugin serves the eight routes and the Vantage page. The metric-gated ramp guard is not ported. |
| `builtin_steps` | raw-pg-sql | (b) | The built-in SQL and HTTP steps of a stored DAG (issue #3246). `PostgresTarget` runs a step statement on an app database, not on the Harvest store. It wraps a query in a CTE with `row_to_json`, and it opens the transaction with `BEGIN READ ONLY` and `SET LOCAL statement_timeout`. Ported: `SqliteTarget` in `crates/autumn-harvest-sqlite/src/builtin_steps.rs` reads the column values in Rust, and it refuses a statement that SQLite does not mark read-only. |
| `cached_stmt` | diesel, raw-sql | (b) | Keeps a constant-text statement prepared (issue #2651). Its trait impls name the Postgres backend and the statement cache of `diesel-async`. `rusqlite` caches a prepared statement by its text with `prepare_cached`, so a SQLite store needs no mark. A constant fragment is plain text, which a port writes into its own statement. |
| `calendar` | diesel | (a) | Plain CRUD. Shipped for named calendars in `crates/autumn-harvest-sqlite/src/calendar.rs`. |
| `codec_rotation` | diesel, interval-sql, raw-pg-sql, raw-sql, to_regclass | (b) | Lazy re-encryption sweep (issue #948). Every Postgres-ism is a rewrite, not a capability: `::jsonb`/`::TEXT` casts, a `JOIN LATERAL` over the payload-field allowlist, a `~` regex validating the stored key id, and a `to_regclass` probe for the cursor table. The `~` check is the only awkward one — validate the key id in Rust, as the decoder already does. No claim, no lock: the sweep is a batched scan whose writes are compare-and-swaps. The SQLite runtime ports it: `sweep_codec_reencryption_once` keeps the cursor in `harvest_codec_rotation_cursor` and reads each envelope in Rust. Its column sweep covers the completion delivery payload and the dead letter input, as the Postgres `CODEC_COLUMNS` do. |
| `completion_callback` | diesel, skip-locked, row-lock, to_regclass, raw-pg-sql, raw-sql | (c) | Two-transaction claim scanner; multi-worker delivery dropped. The SQLite backend writes the delivery rows in the terminal transaction, with the shared planner. Its delivery pump claims and applies them on the writer, and posts them off it. The list and redrive routes, and the replay of a `CALLBACK` dead letter, use the shared `redrive_plan`. The batched `Delivered`/`Backoff` outcome writes bind their `unnest(...)` arrays with explicit `::uuid[]`/`::int4[]`/`::timestamptz[]`/`::text[]` casts — a dialect rewrite (`CAST(x AS t)`), not a capability gap. |
| `completion_trigger` | diesel, interval-sql, skip-locked, advisory-lock, raw-sql | (c) | Terminal-commit fan-out; claim semantics dropped. The outbox relay's backoff deadlines are computed as `clock_timestamp() + make_interval(secs => …)` (issue #1392) — integer epoch ms for the interval arithmetic, as `build_routing` does. |
| `concurrency` | diesel, skip-locked, advisory-lock, raw-pg-sql, raw-sql | (c) | Was a pure consumer of the claim invariant; the latest-wins supersede path (#811) added a `pg_advisory_xact_lock(hashtext(key)::bigint)` critical section and a raw candidate scan of its own. Per-key fleet limits are meaningless single-writer, and the advisory lock is subsumed by the single write lock. |
| `context` | diesel, listen/notify | (c) | Wakeup path; no push primitive exists. |
| `cross_shard_child` | diesel, interval-sql, raw-pg-sql, raw-sql, row-lock, to_regclass | (c) | The cross-shard child relay (#956). Not a translation problem — the module exists **because** there is more than one database. A single-file SQLite deployment has exactly one shard, so the whole capability (placement, the relay, the outbox row) has nothing to do there. Slot mode of the plugin has many files, so `cross_slot_child` keeps the same table, the same core decision and the same relay steps over its files. Its own mechanisms are mild (Diesel, one `FOR UPDATE` on the parent row before the terminal append — subsumed by the single write lock — a raw `INTERVAL` retry-backoff predicate that would become integer epoch ms exactly as `build_routing` does, and a `to_regclass('…')::text` probe that lets the relay skip quietly on a database whose migrations have not run — `sqlite_master` answers the same question); the coupling is architectural, not syntactic. |
| `debounce` | diesel, skip-locked, to_regclass, raw-pg-sql, raw-sql | (c) | Scanner claim; `sqlite_master` probe for the table check. The upsert merges completion callbacks with JSONB `\|\|` over `'[]'::jsonb` defaults (JSON1 `json_patch`, as `batch` does). The pre-fire lock ordering lives in `quota_lock_order`. |
| `decision_owner` | diesel, interval-sql, raw-pg-sql, raw-sql, skip-locked | (c) | Owner lease of each decision partition (#2251). The fence calls a PL/pgSQL function that takes the row `FOR KEY SHARE` with a bounded `lock_timeout`, and the drain is a `FOR UPDATE` wait. A batch acquisition skips locked rows with `SKIP LOCKED` (#2296). A single process has no second owner, so a SQLite port drops the lease and the fence. |
| `dlq` | diesel, raw-pg-sql, raw-sql, row-lock | (b) | Row lock on replay/redrive; subsumed by the single write lock. The newest-age probe `DLQ_NEWEST_AGE_SQL` (#2401) uses `EXTRACT(EPOCH ...)` and a `::BIGINT` cast. SQLite computes the age with `unixepoch()`. The SQLite runtime ports the store: each Harvest file holds the dead letters of its own runs, and the pure model in `dlq_model` serves both backends. |
| `durable_promise` | diesel | (b) | Settles through `signal::send_signal_idempotent`, so it has the `signal` row lock (issue #1985). |
| `entity_state` | diesel, raw-pg-sql, raw-sql | (b) | Keyed-entity state projection (#2259). A PL/pgSQL `AFTER INSERT` trigger on `harvest_events` upserts the row, and the reads cast `$2::text`. SQLite has `AFTER INSERT` triggers and `ON CONFLICT DO UPDATE`, and its single writer gives the same atomicity. ADR 0006 records the port plan. |
| `erase` | diesel, raw-sql, row-lock | (b) | Scrub holds a row lock; subsumed by the single write lock. The task row scrub is one hand-written `UPDATE` with `CASE` and `IS DISTINCT FROM`. SQLite writes `IS NOT` for `IS DISTINCT FROM`, so it is a direct transcription. The SQLite runtime ports it: `erase_workflow_payloads` reads each gate and scrubs each row in one write transaction. |
| `error` | diesel, skip-locked | (c) | **Comment-only consumer, like `concurrency` above and `store` below.** `SuspendedClaimAmbiguous` (issue #1182) represents the ambiguity a `SKIP LOCKED` claim probe can produce; a single-writer engine has no such ambiguity to represent, so the variant itself would not exist there. |
| `event_batch` | diesel, skip-locked, to_regclass, raw-pg-sql, raw-sql | (c) | Scanner claim. |
| `execution` | diesel, skip-locked, row-lock, advisory-lock, interval-sql, raw-pg-sql, raw-sql | (c) | Start/reuse matrix under `FOR UPDATE`; row-lock ordering is load-bearing. Issue #1596 review added `pg_advisory_xact_lock(hashtext(key)::bigint)` ahead of the row lock, closing an admission race between concurrent starts and a reconciled seal; subsumed by the single write lock. |
| `external_target_location` | diesel | (c) | Placement-aware resolution for `workflow_id`-addressed signal/cancel (#1146). Like `cross_shard_child` above, the coupling is **architectural, not syntactic**: the module exists *because* there is more than one database. It answers "which shard holds this business key?" by fanning a read across every expected shard and merging the per-shard answers. A single-file SQLite deployment has exactly one shard, so the fan-out has nothing to do — the engine's own single-shard short-circuit already skips it — and the whole module would be dropped, leaving the shard-local resolver it delegates to (`execution::resolve_execution_id_by_workflow_id`) as the entire answer. Its lone mechanism is the `AsyncPgConnection` in its signatures. |
| `external_task` | diesel, row-lock | (b) | `find_by_token_locked` serialises completion/failure; subsumed. The SQLite plugin serves the token routes and the handoff reads with the Postgres bodies. |
| `fairness_keys` | diesel, skip-locked, advisory-lock, raw-pg-sql, raw-sql | (b) | Fairness-key weight overrides and state prune (issue #1976). The claim-time logic lives in `queue`. The advisory lock serialises the 1,000-override cap check, and prune skips locked rows; the single write lock subsumes both. The only cast is `$3::TEXT`, a dialect rewrite. The SQLite runtime stores the overrides in each file with the shared rules, and the plugin serves the weight routes. A run on SQLite takes no key, so its claim reads no weight. |
| `fork` | diesel, raw-pg-sql, raw-sql | (b) | Non-destructive fork of a run (issue #2000). It copies a history prefix to a new root execution, in chunks of 1,000 rows. The source row, each ancestor and the record source are read `FOR SHARE` through the Diesel builder. The single write lock subsumes those share locks. The history-cap check sums `pg_column_size(event_data)` over the stored fork rows with a `::BIGINT` cast; SQLite's `length(event_data)` is a direct substitute, as for `quota`. |
| `gauge_election` | diesel, interval-sql, raw-sql | (b) | One elected gauge reader per shard (#2679). It uses the `scanner_lease` upsert. Its row write is a data-modifying CTE that deletes old rows, so SQLite splits it into two statements. `clock_timestamp()` and `make_interval` become integer epoch ms. A single process has no peer, so the election can also simply be off. |
| `group_commit` | diesel, raw-sql | (b) | Group commit of one decision partition (issue #2256). Waiting decisions share one transaction, with a nested transaction (`SAVEPOINT`) each. The only raw SQL is a `SELECT 1` probe after a failed stage, which runs as written on SQLite. SQLite has `SAVEPOINT` too. The batch fence goes through `decision_owner`, which a single-process port drops, so the lane keeps only its batching. |
| `handle` | diesel | (a) | Read paths. |
| `heartbeat` | diesel | (a) | Batched last-write-wins update. |
| `hot_swap` | diesel | (a) | **Nothing to port: the match is a doc comment.** The runtime workflow-module registry (issue #967, behind the `hot-code-swap` feature) is a purely in-process table of compiled WASM modules and never touches a connection. `diesel_async` appears once, in prose explaining why the method is named `load_module` rather than `load` — `RunQueryDsl`'s blanket impl would otherwise capture the shorter name. Kept as a row rather than an exclusion because the audit is grep-level by design and will keep finding it. |
| `hot_swap_store` | diesel, raw-sql | (b) | The `harvest_workflow_modules` table (issue #967, `hot-code-swap` feature): publish, fetch, list, retire. The raw SQL is upserts and one `UPDATE`; the only constructs needing a rewrite are `octet_length` → `length`, `now()` → `datetime('now')` and `ON CONFLICT DO NOTHING`, which SQLite spells identically. No Postgres-only syntax was identified, hence (b) rather than (c) — but it hand-writes SQL, so not (a). |
| `ledger_census` | diesel | (a) | Test instrumentation behind the `ledger-census` feature (issue #2425). A Diesel instrumentation hook records the SQL that a test sends. It sends no SQL of its own, so it has nothing to port. |
| `lib` | diesel | (a) | `embed_migrations!()` only. |
| `llm_budget` | diesel, interval-sql, raw-pg-sql, raw-sql | (b) | The LLM budget read (#1997). One read with four `SUM` aggregates over the #1996 ledger, joined to the run for the tenant key. `NOW() - $2 * INTERVAL '1 second'` becomes epoch milliseconds, and the `::BIGINT` casts drop. No write, no lock and no scanner. The SQLite backend ports it as one read of its own ledger, in `runtime/admission/quota.rs`. |
| `llm_ledger` | diesel, raw-pg-sql, raw-sql | (b) | Agent cost ledger (issue #1996). One Diesel `insert_into` of plain rows, inside the caller's completion transaction. `spend_for_search_attrs` sums the rows of the runs whose `search_attrs` hold a pair, for the mesh budget of the agent crate. Its `@>` test becomes a `json_extract` equality, and the `::bigint` casts drop. The SQLite agent crate already sums the same rows in Rust with `sqlite::LedgerSpend`. |
| `migrate` | diesel, raw-sql, to_regclass | (c) | Applies the Postgres migration set to a dedicated Harvest database (issue #1240). The ledger CRUD and the `to_regclass` probe are mechanical (`sqlite_master`), but the payload is 96 files of Postgres DDL: `autumn-harvest-sqlite` declares its own schema rather than translating them, so there is nothing here to port. |
| `models` | diesel, interval-sql | (c) | Postgres type layer (`Jsonb`/`Timestamptz`/`Interval`/`Uuid`); reimplemented wholesale. The `interval-sql` flag is the `sql_types::Interval` that `TaskQueueItem` names for its split columns in a by-name load (issue #2492). |
| `mutex` | diesel, advisory-lock, to_regclass, interval-sql, raw-pg-sql, raw-sql | (b) | Advisory lock subsumed by the write lock; lease TTL as epoch ms. |
| `notify` | diesel, listen/notify, raw-pg-sql, raw-sql | (c) | **The one mechanism with no SQLite equivalent at all.** Polling replaces it. The execution event stream and the change stream of the plugin wake on the change notes of the runtime, through an in-process hub. |
| `overlay_log` | advisory-lock, diesel, raw-sql | (b) | The agent profile overlay log (issue #2371). An append upserts a head row and inserts a version in one statement. An activation locks the head row `FOR UPDATE` and compares the pointer; the single write lock subsumes it. A refine policy write and an auto adoption take one advisory lock per kind (issue #2394); the single write lock subsumes it too. Shipped in `crates/autumn-harvest-sqlite/src/overlay_log.rs` with an `IMMEDIATE` transaction and the same guard triggers. |
| `owner_disk_cache` | diesel | (c) | The owner-local disk cache (issue #2258, `owner-disk-cache` feature). It keeps decided histories in sealed local SQLite files, to save the Postgres history read of a cold decision. The diesel match is its reconcile lookup of `RUNNING` runs. Issue #2260 adds the entity SQL projection, which reads its pointer and snapshot through `entity_state`. The SQLite backend already reads history from a local file, so the module has nothing to save there and is unused, like `partition`. |
| `partition_archive` | advisory-lock, diesel, raw-pg-sql, raw-sql, to_regclass | (c) | Export of aged `harvest_events` partitions before the drop (issue #2009). It exists only to feed `partition`'s drop path, which the SQLite backend does not have. The keyset read, the `to_jsonb` row lines, the `sha256` row checksum under `SHARE`, the export advisory lock and the marker probe all serve that path. Under the SQLite backend the module is unused, like `partition` itself. |
| `partition` | diesel, raw-pg-sql, raw-sql | (c) | Native Postgres declarative partitioning of `harvest_events` (issue #958). Nothing to translate: SQLite has no partitioned tables, no `ATTACH PARTITION`, and no metadata-only `DROP TABLE`-as-reclamation — and it does not need them. The pain this module removes is dead-tuple bloat and autovacuum pressure from row-level retention deletes, neither of which a single-writer SQLite file exhibits in the same way (`DELETE` there is followed by an incremental vacuum the single writer already owns). The whole module is a no-op under the SQLite backend, which is why it is (c) rather than a port: it is Postgres-specific *relief for a Postgres-specific problem*. |
| `pg_tls` | diesel | (c) | The transport for the connections Harvest opens itself: `sslmode`, TLS through rustls and the `tokio-postgres` connector. The diesel match is the `AsyncPgConnection` it returns. SQLite is a local file with no network transport, so there is nothing to port. |
| `poison_pill` | diesel, skip-locked, row-lock, interval-sql, raw-pg-sql, raw-sql | (c) | Crash reclaim keyed on *peer* worker liveness — no peers single-writer. |
| `pool` | diesel | (b) | Engine pool timeouts (issue #1788). The deadpool acquire bound is backend-neutral. The per-role session limits are Postgres `SET`s: `busy_timeout` replaces `lock_timeout`, and a progress-handler interrupt replaces `statement_timeout`. A single-writer file has no idle transaction that holds back vacuum. |
| `pq_tls` | advisory-lock, diesel, raw-pg-sql, raw-sql, row-lock | (b) | The stored TLS key exchange policy of the fleet (issue #2920), in `pq_tls::store`. One singleton row: a read, and a write that takes `pg_advisory_xact_lock`, reads the row `FOR UPDATE` and upserts it. The single write lock subsumes both locks, and `ON CONFLICT` is the same in SQLite. The rest of the module is the rustls provider, which sends no SQL. The SQLite twin is `tls_policy.rs` in `autumn-harvest-sqlite`. It keeps the same singleton row in the control file, and its write transaction holds the write lock from its start. |
| `progress` | listen/notify | (b) | Shared rules of progress chunks and durable streams. The module sends no SQL. The match is its doc text on the Postgres `pg_notify` wire envelope and its size cap. The Postgres store sends each chunk with `pg_notify`. SQLite has no LISTEN/NOTIFY, so its runtime gives the chunks of a committed cycle to a `ProgressSink`, under the same cap. |
| `queue` | diesel, skip-locked, row-lock, advisory-lock, listen/notify, interval-sql, raw-pg-sql, raw-sql, to_regclass | (c) | The claim path itself. Reimplemented on `BEGIN IMMEDIATE`. The optional claim slots key their advisory locks by a `to_regclass` tag of the task-queue table. A single writer needs no slot. |
| `queue_pause` | diesel, skip-locked, advisory-lock, raw-pg-sql, raw-sql | (c) | Claim-time gate. The SQLite runtime ports the gate for activity tasks. A run has no queue there, so a queue hold does not hold decision cycles. The SQLite plugin serves its routes. |
| `quota` | advisory-lock, diesel, raw-pg-sql, raw-sql | (b) | Admission-time check inside the start transaction, no scanner. `pg_advisory_xact_lock(hashtext(key)::bigint)` serialises concurrent admissions for the same key — subsumed by the single write lock. The `history_bytes` aggregate sums `pg_column_size(event_data)`; SQLite's `length(event_data)` is a direct substitute. |
| `quota_lock_order` | diesel, raw-pg-sql, raw-sql | (b) | Deadlock-free ordering of a claimed scanner batch (issues #1230, #1752), extracted from `debounce` and `throttle` so both scanners share one ordering. One `sql_query` resolves every distinct quota key's real advisory-lock id with a `hashtext(n)` round trip over `unnest($1::text[])`, so a batch fires in lock-id order and two scanner transactions cannot form an ABBA cycle on `quota`'s advisory locks. `hashtext` is a Postgres implementation detail with no SQLite counterpart, but nothing needs it there: the advisory locks it orders are subsumed by the single write lock, so the resolution pass has nothing to resolve and the sort falls back to the claim order. It is (b) rather than (a) only because the SQL is hand-written and must be read rather than inferred from the ORM. |
| `quota_reconcile` | diesel, raw-pg-sql, raw-sql | (b) | Periodic backfill sweep for pre-upgrade `quota_key` rows (issue #1226). Its own SQL text is one candidate scan and one `UPDATE ... WHERE id = $2 AND quota_key IS NULL`. The scan (issue #1631) seeks per registered workflow name: `unnest($1::text[])` feeds a `CROSS JOIN LATERAL` keyset-cursor subquery (`$2::uuid`, `ORDER BY id LIMIT $3`), so scan cost is bounded by batch size rather than by the unrelated `NULL` backlog. Both tokens are dialect rewrites, not capability gaps: SQLite has no `LATERAL`, so the per-name seek becomes a `UNION ALL` of one keyset-bounded `SELECT` per name built from the registry list (or a correlated subquery), and the `unnest` array bind becomes an `IN (?, ?, ...)` placeholder list. It is (b) rather than (a) because the SQL is hand-written and must be read rather than inferred from the ORM. Two mechanisms live one call away rather than in this module's own source, so they are attributed to the modules that actually contain them, matching how `execution`'s row treats the identical pattern: the write takes `pg_advisory_xact_lock` through `quota::lock_quota_key` (counted on `quota`'s row) to serialize with a concurrent admission for the same key -- `WHERE quota_key IS NULL` on both the scan and the write is what makes two concurrent SWEEPS safe on its own, the lock exists for the admission race specifically -- and every write asserts the cross-region DR fence through `replication::assert_fence` (counted on `replication`'s row), the ordinary-CRUD half that row already notes "would survive" a port. |
| `ramp_guard` | diesel, raw-pg-sql, raw-sql | (b) | Metric-gated build-ramp abort (issue #1814). Every statement is a rewrite, not a capability gap. The per-step outcome count uses `COUNT(*) FILTER (WHERE ...)` (SQLite 3.30+) and `starts_with` (a `substr` or `LIKE` prefix test in SQLite). The abort is a compare-and-swap `UPDATE` on the policy row, pinned to its `updated_at`. `SET LOCAL statement_timeout` and `lock_timeout` have no SQLite equivalent; `busy_timeout` covers the lock wait, and the single write lock subsumes the rest. The abort markers are a JSONB list: the clear prepends with `||`, a lost clear tests `@>`, and the prune filters `jsonb_array_elements` against `= ANY($2)`. SQLite JSON1 rewrites each with `json_insert`, `json_each` and an `IN` list. The `ramp_id` reset trigger ports as a SQLite `BEFORE UPDATE` trigger. The multi-pool merge and the abort markers have nothing to do on a single-file deployment with one pool. |
| `remote_task_db` | diesel, raw-sql | (b) | Remote task poller and settle (issue #2006). The scan selects the handle event with `event_data -> 'data' ->> 'token'`; SQLite JSON1 has the same `->`/`->>` operators (3.38+). The settle takes its row locks through `external_task`; the single write lock subsumes them. No claim: two pollers can read one task, and the first settlement wins. The SQLite backend runs external activities (#2607), but the poller reads Postgres only, so it has no remote task calls today. |
| `replication` | advisory-lock, diesel, interval-sql, raw-pg-sql, raw-sql, to_regclass | (c) | Cross-region DR fencing and RPO measurement (issue #954). The **most** Postgres-bound module in the inventory: it reads `pg_stat_replication`, `pg_replication_slots`, `pg_current_wal_lsn()` and the `pg_lsn` type, none of which SQLite has in any form — there is no replication to observe, so there is nothing to translate. The fencing epoch itself is ordinary CRUD and would survive; the measurement half does not. Advisory lock subsumed by the single write lock; `make_interval(secs => …)` as epoch ms. The startup DR-marker probe (issue #1823) checks `to_regclass` for the fence table, a `sqlite_master` lookup. |
| `reset` | diesel, row-lock | (b) | Fork takes a row lock before appending; subsumed. |
| `retention` | diesel, skip-locked, row-lock, raw-pg-sql, raw-sql | (c) | Batched delete scanner with claim. The SQLite purge in `crates/autumn-harvest-sqlite/src/retention.rs` skips a run under an active legal hold, with the predicate of `legal_hold_active`. With a summary policy, it writes the summary row of each run in the delete transaction. It keeps a `CALLBACK` dead letter and a delivery that is not `DELIVERED`, and reclaims each `DELIVERED` delivery whose run is gone, as the Postgres tick does. |
| `row_guard` | diesel, row-lock | (a) | The `CASE` wrap that keeps a by-id or by-execution task row statement on its key index, and a list of those statements for a plan test. It sends no SQL of its own. The `FOR UPDATE` is a statement sample that the test only plans. SQLite has no generic plan cache and no partial-index tie, so it needs no wrap. |
| `run_defaults` | advisory-lock, diesel, interval-sql, raw-pg-sql, raw-sql, row-lock, skip-locked | (b) | Operator overrides of per-type SLA, timeout, chain cap and concurrency limit (issues #2387, #2406, #2407). Keyed reads, an upsert and a delete under `FOR UPDATE`. A per-type `pg_advisory_xact_lock` serializes changes and recompute batches, which the single write lock subsumes. The recompute is one batched `UPDATE ... FROM` with interval arithmetic, which SQLite needs rewritten as epoch arithmetic. The concurrency raise is a batched `UPDATE ... FROM` with `FOR UPDATE SKIP LOCKED`, which the single write lock subsumes. Parity is #2390. The SQLite twin in `crates/autumn-harvest-sqlite/src/run_defaults.rs` stores the override and runs the recompute as one portable `UPDATE` with epoch arithmetic, batched over a keyed subquery. A SQLite file stores no cap on a task row, so it needs no raise. |
| `scanner_lease` | diesel, interval-sql, raw-sql | (b) | Per-shard scanner lease (#1795). The upsert with `ON CONFLICT ... DO UPDATE ... WHERE` and `RETURNING` works on SQLite 3.35+, and `make_interval` becomes integer epoch ms. A single process has no peer to elect, so the lease can also simply be off. |
| `schedule_decision` | diesel | (a) | Append-only decision log. The SQLite tick writes the same log to its own `harvest_schedule_decisions`. |
| `schedule_override` | diesel, raw-pg-sql, raw-sql, row-lock | (b) | Operator overrides for code-declared schedules (issues #2385, #2386). Plain keyed reads, an upsert and a delete. The patch takes `FOR UPDATE` on the override row; the single write lock subsumes it. The pass fingerprint hashes each row's `xmin`, which SQLite lacks. SQLite needs no fingerprint, because it has no tick that rewrites a row: an upsert merges the stored override itself. Shipped for workflow schedules in `crates/autumn-harvest-sqlite/src/schedule.rs` (#2390). A DAG override takes the same row, with the shared `ScheduleOverridePatch` merge. |
| `scheduler` | diesel, row-lock, advisory-lock, interval-sql, raw-pg-sql, raw-sql | (b) | Cron/interval arithmetic as epoch ms. The SQLite tick in `crates/autumn-harvest-sqlite/src/schedule_tick.rs` follows its order and calls its catch-up and overlap plans. |
| `schema` | diesel | (c) | Diesel `table!` definitions; reimplemented wholesale. |
| `sessions` | diesel, row-lock, interval-sql, raw-pg-sql, raw-sql | (b) | Lease expiry as epoch ms. |
| `signal` | diesel, row-lock | (b) | Insert under a row lock; subsumed by the single write lock. |
| `shard` | diesel | (a) | Routing and pool construction. The router itself is pure arithmetic over shard ids; the only Diesel contact is `ShardedDbPool::from_dsns` building a connection pool per shard (issue #964). A single-file SQLite deployment has exactly one shard, so this is a one-entry map rather than a port. |
| `shard_rebalance` | diesel, interval-sql, raw-pg-sql, raw-sql, skip-locked | (c) | Migrating quiescent executions between shards (issue #964). Coupled the same way `cross_shard_child` is: the module exists **because** there is more than one database, so under a single-file backend the whole capability has nothing to do and would be dropped wholesale rather than translated. Its syntax is Postgres-bound throughout — the copy round-trips whole rows through `to_jsonb` / `jsonb_populate_record` / `jsonb_to_recordset` (SQLite's JSON1 has no record-shaped equivalent, and the point of using them is schema-drift safety, which a hand-written column list would lose), and the cutover is one statement built from data-modifying CTEs whose `sealed` output feeds two further `UPDATE`s — SQLite's CTEs cannot contain DML at all, so the atomic seal-and-cancel would have to become several statements inside the single write lock. The rebalance-resume claim (issue #1839) adds a `SKIP LOCKED` claim and a `make_interval` grace period; a single-shard deployment has no rebalance to resume. |
| `shared_json` | diesel, raw-sql | (b) | `Arc<serde_json::Value>` newtype that the start path shares across four structs (issue #1733). The only coupling is a `ToSql`/`FromSql` pair for the Postgres `Jsonb` type. The `raw-sql` flag is a false positive: a unit-test helper is named `assert_sql::<T>()`, which matches the `sql::<` pattern; the module issues no SQL of its own. A SQLite backend writes the same impl pair over `Text`. |
| `start_idempotency` | diesel, to_regclass, interval-sql, raw-sql | (b) | `ON CONFLICT` upsert has a direct SQLite form. Shipped in `crates/autumn-harvest-sqlite/src/start_idempotency.rs`, which reuses the key checks and the window constants of this module. Each Harvest file holds the claims of its runs, and the claim commits with the start. |
| `store` | diesel, advisory-lock, raw-pg-sql, raw-sql, row-lock, skip-locked | (c) | **Consumer of the claim invariant — issues no `SKIP LOCKED` SQL of its own.** Event append itself is (a); its TOCTOU assumption is not. The history byte cap (issue #1804) sums `pg_column_size(event_data)` with a `::bigint` cast. SQLite has no `pg_column_size`; `length(event_data)` is the nearest stand-in. The durable stream append (issue #2083) takes an advisory lock on the run. The single write lock subsumes it. |
| `stored_dag` | advisory-lock, diesel, raw-sql | (b) | The stored DAG definition store (issue #3202). A publish inserts a version with `ON CONFLICT DO NOTHING`. An activation takes one advisory lock per DAG name, reads the head, and upserts it with one log row; the single write lock subsumes the lock. Ported: `SqliteDagStore` runs the same kernel in an `IMMEDIATE` transaction. |
| `summary_child_links` | diesel, raw-sql | (b) | The child links that a purge keeps with the summary of a parent. A read of the child start events, an insert from `unnest($2::uuid[])` with `ON CONFLICT DO NOTHING`, and a keyed read. A foreign key with `ON DELETE CASCADE` removes the links with their summary. Shipped in `crates/autumn-harvest-sqlite/src/summaries.rs` as one `INSERT OR IGNORE ... SELECT` over `json_each`, and a delete trigger stands in for the foreign key. |
| `swarm_board` | diesel, raw-pg-sql, raw-sql | (b) | The board of an agent swarm (issue #2814). An item write is a compare-and-swap on a `rev` column, one statement each. A post or a verdict takes its `seq` from a counter row in one statement, and the counter lock keeps the commit order. A merge locks the main row, then the item row, `FOR UPDATE`, and writes both with the verdict; the single write lock subsumes the locks. Shipped in `crates/autumn-harvest-sqlite/src/swarm_board.rs` with an `IMMEDIATE` transaction and the same guard triggers. |
| `table_split` | diesel | (c) | Bridges the core and extension `table!` declarations of a table over 32 columns (issue #2492). Its trait impls name the Postgres backend, so a SQLite backend rewrites them with its own schema. |
| `testing` | diesel | (a) | Test-only helpers. |
| `throttle` | diesel, skip-locked, to_regclass, gen_random_uuid, raw-sql, raw-pg-sql | (c) | Token-bucket scanner claim; the accrual formula itself (issue #945) lives behind `queue::effective_available_tokens_expr`. The pre-fire pass that sorts a claimed batch by advisory-lock id (issue #1230 Finding 2) now lives in `quota_lock_order`, which carries its `unnest($1::text[])` cast; the scanner's own SQL is the claim, the deferred-start insert and plain CRUD. The claim takes the head rows of each ready bucket with `JOIN LATERAL` (issue #2835). The SQLite store does it with a recursive walk of the held keys and a correlated `IN`. |
| `time_sql` | diesel | (b) | Diesel wrapper types for jiff values (ADR 0018): `timestamptz` and `date` reads that clamp, and the `interval` mapping. They name the Postgres backend. A SQLite backend stores integer microseconds, as `autumn-harvest-sqlite` does, so each wrapper maps to an integer column. |
| `timeout` | diesel, skip-locked, row-lock, advisory-lock, raw-pg-sql, raw-sql | (c) | The scanner family; lock ordering vs the claim path is load-bearing. The operator fail-now runs on SQLite as `fail_activity_now`. A drain on SQLite finalizes only while its claim is current, which replaces the row lock. The SLA breach scan runs on SQLite as one `UPDATE ... RETURNING` at the end of each drive pass. |
| `tx_pipeline` | diesel | (b) | Sends `BEGIN` in one pipeline with the first reads, to save a network round trip. SQLite runs in the process of the worker, so it needs no pipeline. |
| `tx_retry` | diesel | (b) | Runs a transaction again after a Postgres `40P01` (deadlock) or `40001` (serialization) abort (issue #1822). It matches the English message text and checks the Diesel transaction depth. A single SQLite writer has no lock cycle. The substitute retries `SQLITE_BUSY` instead, or does nothing. |
| `upgrade_check` | diesel, interval-sql, raw-pg-sql, raw-sql | (b) | Read-only pre-deploy upgrade check (issue #1995). It lists in-flight runs with `= ANY($1)` and a `$2::text` cast, and reads `execution_timeout` as an `Interval`. SQLite takes `IN (...)`, no cast, and an integer duration. |
| `usage` | diesel, raw-pg-sql, raw-sql | (b) | Aggregate reads, but through `JOIN LATERAL`, `EXTRACT(EPOCH …)` and `::` casts. Rewrite as a correlated subquery + `strftime`/`CAST`. The SQLite port in `crates/autumn-harvest-sqlite/src/admin_reads.rs` runs four reads and merges them by group. |
| `version_gate_retirement` | diesel, raw-pg-sql, raw-sql | (b) | Marker scan over JSONB `#>>` with a `~ '^[0-9]{1,19}$'` guard. SQLite has no regex — substitute `GLOB`/`CAST`. The SQLite port in `crates/autumn-harvest-sqlite/src/version_reads.rs` reads the markers by run and checks the digits in Rust. |
| `version_usage` | diesel, raw-pg-sql, raw-sql | (b) | Same JSONB-path + POSIX-regex shape as `version_gate_retirement`. The SQLite port shares its marker read. |
| `wasm_store` | diesel, advisory-lock, raw-pg-sql, raw-sql | (b) | Content-hash upsert; advisory lock subsumed. |
| `worker` | diesel, skip-locked, row-lock, advisory-lock, listen/notify, raw-pg-sql, raw-sql, interval-sql | (c) | The dispatch loop; wakeups and persistence are interleaved. |
| `workers` | diesel, interval-sql, raw-pg-sql, raw-sql | (b) | Fleet registry rows, but the sticky-lease filter embeds `NOW()` and the capability-miss fleet lookup adds an `INTERVAL` liveness window plus a `queues @> to_jsonb($2::text)` containment test. SQLite: `CURRENT_TIMESTAMP`/epoch ms; JSON1 `EXISTS (SELECT 1 FROM json_each(queues) …)` for the containment. |
| `write_ledger` | advisory-lock, diesel, raw-sql, row-lock | (b) | The opt-in write ledger of agent writes (issue #3072, epic #2972). The export claim takes the cursor row `FOR UPDATE` and stamps a dense seq and a keyed chain, as `audit_chain` does. The cursor provisioning takes a database-wide advisory lock, so two shards never both create a cursor. The single write lock subsumes both locks. The SQLite twin ships in `autumn-harvest-sqlite`: `write_ledger.rs` and `write_ledger_export.rs`. |

The shape matters more than the totals. The (a) column is genuinely
mechanical CRUD. The (b) column is dominated by **pessimistic row locking**:
every module that takes a blocking `.for_update()` lock is
portable only because the single-writer model subsumes the lock — the same
argument that carries the advisory locks. The (c) column is narrow but
load-bearing: it contains the claim path, the wakeup path, the scanner family,
the start/reuse matrix, and the type layer. **Those are precisely the modules a
`StorageBackend` trait would have to abstract, and precisely the ones whose
semantics do not survive abstraction.**

Row locking deserves its own line because it is the mechanism most likely to
be mistaken for plain CRUD. A first cut of this inventory classified `dlq`,
`erase`, `external_task`, `reset` and `signal` as (a) — they *look* like
straightforward inserts and updates, and their Diesel coupling is
unremarkable. All five in fact hold a `SELECT … FOR UPDATE` row lock to
serialise concurrent writers (`external_task::find_by_token_locked` is the
clearest case: it exists solely to serialise completion against failure).
Under a single writer that lock is free; under any multi-writer substitute it
is load-bearing. Misreading it as CRUD is exactly the error that would make a
port look cheaper than it is.

---

## Sizing a hypothetical `StorageBackend` seam

This seam was **not built**. This section costs it so the option is closed
with a reason rather than left as folklore.

### What it would have to cover

A trait that genuinely allowed a second backend would need, at minimum:

1. **Event store** — append (with the sequential-id contract), load, delta-load.
   *Trait-able cleanly.* ~6 methods.
2. **Task queue** — enqueue, claim, complete, fail, requeue, park, wake, plus
   the timer and signal tables. *This is the most demanding method.* The claim
   method's contract is not "give me a task"; it is "give me a task **such that
   no concurrent claimer can also get it**, without blocking on rows other
   claimers hold". That postcondition **is** statable as a trait contract
   independent of SKIP LOCKED — but the two backends satisfy its two clauses
   very differently, and one of them fails outright. See *Why the seam is the
   wrong shape*.
3. **The scanner family** — `timeout`, `retention`, `poison_pill`, `debounce`,
   `throttle`, `completion_callback`, `event_batch`: seven claim-batch-mutate
   loops, each relying on `FOR UPDATE SKIP LOCKED` for its concurrency safety.
   (Those seven are part of the `skip-locked` modules in the table above; the
   rest are `queue`/`queue_pause`/`execution`/`completion_trigger` plus the
   comment-only consumers described above. That count is kept current by CI,
   not by this prose.)
4. **Coordination primitives** — advisory locks with a *defined lock ordering*
   (documented in `timeout.rs` and the mutex work) and the notification
   channel.
5. **The type layer** — `models.rs`/`schema.rs`, ~2 500 combined lines (~100 KB)
   of Diesel definitions bound to Postgres column types.
6. **Migrations** — 83, in Postgres DDL.

### Why the seam is the wrong shape

The trait's hard part is not the method list. It is that **the two backends do
not share a concurrency model.** Postgres harvest is a multi-worker, multi-
replica fleet coordinating through the database. SQLite harvest is one writer
with a global write lock.

An earlier draft turned that into a dichotomy: a trait must either encode the
Postgres *mechanism* (SKIP LOCKED, advisory-lock ordering, push notification),
leaving every guarantee unverifiable on the SQLite side, or encode a weaker
intersection that strips the Postgres path of the coordination that makes it
correct. **That was a false dichotomy**, and — like the performance claim
corrected in the next section — it is fixed here rather than quietly dropped.

A trait *can* state the behavioural postcondition instead of the mechanism —
"a claimed task is claimed by exactly one caller, and claiming does not block
behind claims on unrelated rows" — and such a contract is verifiable against
both implementations. A guarantee that one backend satisfies trivially is not
thereby unverifiable: a single-writer test can still assert exclusivity, and
will pass. What the backends do not share is the mechanism, and a well-drawn
trait is not obliged to expose one.

Two narrower observations survive, and neither is a dichotomy:

- **The honest postcondition is not trivially satisfied — half of it is
  violated.** Exclusivity is trivial under a single writer. The *non-blocking*
  clause is not met at all: SQLite serialises on a global write lock, so a claim
  waits behind any concurrent write, whether or not it touches a row the claimer
  wants. So a trait stating the honest contract would have one implementation
  that fails it, and a trait weakened to accommodate that would no longer state
  the property the Postgres scanners are built on. That is a real cost of the
  seam — not a proof that the seam cannot be drawn.
- **A trait derived from SQL call sites would have been drawn in the wrong
  place.** `store` and `concurrency` depend on the claim invariant *without
  issuing the SQL* (see the finding above). Mechanically extracting a trait from
  call sites would have abstracted the invariant's writers and orphaned its
  consumers. That constrains how the seam must be *derived* — by human
  judgement, not by generation — not whether it can exist.

**So the trait is buildable.** The recommendation does not rest on impossibility;
it rests on the measured cost of building it, sized next, against the measured
absence of demand for what it would buy.

### Estimated build cost of the seam

| Component | Scope |
|---|---|
| Trait definition + Postgres impl | Every coupled module in the inventory |
| Rewriting scanners against the trait | ~13 modules, each with a concurrency contract to re-specify |
| Type-layer abstraction | `models.rs` + `schema.rs` wholesale |
| Test matrix | Every DB-gated suite runs twice, with per-backend expectations where semantics diverge |
| Ongoing | Every future feature pays the trait tax — and this codebase ships features weekly |

Against a companion crate, which touched **zero** core modules.

---

## Cost to the Postgres path

The seam's cost to the shipped product is the largest single input to the
recommendation — though, per the note below, not a load-bearing one on its own.

**Performance — and what it does *not* depend on.** An earlier draft of this
report asserted that a `StorageBackend` trait would impose dynamic dispatch on
the claim path and force the fused claim query to decompose into multiple round
trips. Both claims were **design-specific, not inherent**, and stating them as
inherent overstated the case. They are corrected here rather than quietly
dropped, because the conclusion should not rest on the weakest argument
available for it.

Two trait designs are possible, and they trade off differently:

| | Fine-grained + `dyn` | Coarse-grained + generic (`<B: StorageBackend>`) |
|---|---|---|
| Dispatch | Virtual call per operation on the hot path | **None** — monomorphised |
| Fused claim CTE | Foreclosed; decomposes into round trips | **Retained** — the whole claim is one trait method, and the Postgres impl keeps its CTE inside it |
| Cost paid instead | Runtime | **Viral type parameters**: `Worker<B>`, the registry, and every function touching storage become generic, plus monomorphisation and compile-time cost |

So the honest position is that a coarse-grained generic seam **avoids both
performance objections**. If performance were the deciding factor, the trait
would be buildable.

**No single argument here is load-bearing — deliberately.** Twice now, an
argument nominated as *the* decisive one has not survived review: first the
dispatch and query-decomposition claims corrected immediately above, then the
"no statable shared contract" dichotomy corrected in *Why the seam is the wrong
shape*. The structural fix is to stop resting a recommendation on one limb. It
rests instead on the audit's measurements, none of which any review round has
disputed:

- **Class (c) holds more than a quarter of the coupled modules** — portable
  only by dropping a capability or reimplementing wholesale — and outnumbers
  the trivially trait-able class (a) at least two to one.
- **Most coupled modules reach for raw SQL**, so their portability cannot be
  read off their Diesel usage at all.
- The **capability losses are documented and unavoidable** on the single-writer
  side (*Known capability losses*, below), so the second backend is not the same
  product with a different file on disk.
- The companion crate delivered that capability at **structurally zero cost** to
  the Postgres path, against a seam sized above at every coupled module.

Each subsection below is a cost, weighed against that. None is offered as a
proof that the trait is impossible; the previous section establishes that it is
not.

**Code complexity.** Harvest's correctness work is overwhelmingly about
concurrency edges — lock ordering, claim-vs-scanner races, the wake-request
mechanism, ABBA-deadlock avoidance. Every one of those fixes reasons about
concrete Postgres semantics. An abstraction layer between that reasoning and
the SQL would make the hardest class of bug in this codebase harder to see.

**Test matrix.** Doubling every DB-gated suite is not the real cost. The real
cost is that most of the interesting ones (multi-worker contention, lock
ordering, HA claim exclusivity) are **meaningless** on the single-writer side,
so the matrix would be mostly skips — carrying the maintenance weight of a
second axis while testing nothing new.

**Blast radius.** The companion crate's cost to the Postgres path is
**zero, structurally**: the dependency edge points one way
(`autumn-harvest-sqlite` → `autumn-harvest`, `default-features = false`), core
has no `rusqlite` dependency in any default build, and `cargo build -p
autumn-harvest` output is byte-unaffected. The one exception is opt-in: the
`owner-disk-cache` feature (issue #2258) adds `rusqlite` as an optional
dependency for its local cache files. It is not in `default` and does not touch
the SQLite backend. This is asserted by
`zero_regression_to_the_postgres_path_is_structurally_true`, not by prose.

---

## Test-suite portability

**No-DB suite: 100% passes, unchanged.** At the audited revision the core no-DB
set is 1849 lib tests plus 1188 integration tests, green with
`--no-default-features`. The SQLite work required no change to any of them —
which is the strongest single piece of evidence that the determinism core was
already backend-neutral.

**SQLite crate: 164 tests green** (43 unit + 120 integration + 1 doc), no
Docker required (`rusqlite` `bundled`).

### The four durability scenarios, and the tests that prove them

Deliverable 2 named four scenarios. Each maps to a named test in
`crates/autumn-harvest-sqlite/tests/integration/durability.rs`, so the "4/4" claim in
the decision summary is checkable rather than asserted:

| Scenario (as worded in the issue) | Test |
|---|---|
| One workflow with two activities and a retry | `two_activities_with_retry` (plus `activity_retry_then_success` for the single-activity retry) |
| One durable timer firing across a process restart | `timer_fires_across_restart` |
| One signal delivery | `signal_delivery_unblocks_workflow` |
| Deterministic replay after a simulated crash | `deterministic_replay_after_crash_does_not_reexecute_activity` |

`orphaned_running_task_is_reclaimed_and_body_reruns` covers the fifth case the
prototype surfaced but the issue did not ask for: a crash *mid-activity*, where
the at-least-once boundary is visible.

Of the Postgres-gated suites, portability splits three ways:

| Category | Portable? | Examples |
|---|---|---|
| Replay determinism, event-schema fidelity | **Yes — and ported.** | Cross-backend replay, golden encoding, typed-failure metadata |
| Single-execution lifecycle | **Yes — ported with substitutes.** | Retry policy/backoff, timers across restart, signals, payload caps, reuse-policy matrix |
| Multi-worker contention | **No — semantically void.** | SKIP LOCKED claim exclusivity, HA scheduler claim (#350), sticky routing (#235), poison-pill peer-liveness reclaim (#367) |
| Fleet/operational surfaces | **No — out of model.** | Sharding. The SQLite plugin now keeps a worker registry on its control database, and Vantage serves its workers, gate and build routing pages. Each Harvest file keeps the build routing state of the SQLite store. |

The third row is the honest one: those tests are not "hard to port", they are
**not meaningful**. A claim-exclusivity test on a single-writer backend asserts
a tautology. Porting them would manufacture false confidence.

### Cross-backend portability evidence

The invariant that the event log is backend-portable is proven, not asserted,
by `sqlite_history_replays_on_core_replayer` in
`crates/autumn-harvest-sqlite/tests/integration/cross_backend.rs`: a history written
by the SQLite backend replays clean on the core `WorkflowReplayer`. Alongside
it, `stored_event_matches_golden_encoding` pins the adjacently-tagged JSON
byte-for-byte and `pg_shaped_history_with_activity_started_is_replay_equivalent`
proves a Postgres-shaped history, with an `ActivityStarted` for each attempt,
is replay-equivalent. The SQLite backend now writes the same start.

**No new `WorkflowEvent` variant was introduced.** That was the point: the
event log is portable *because* the schema did not change.

---

## Recommendation

**Go — as a separate companion crate (option ii). Do not add a
`StorageBackend` trait to core.**

Executed as `autumn-harvest-sqlite` (issue #1068, Phase 5.0; hardened in
Phase 5.1). Rationale, in priority order:

1. **The expensive half is already free.** The determinism core needed no
   abstraction — it was reused verbatim. A trait would have been built to
   share code that was already shareable.
2. **The coupled half should not be shared.** The (c) modules encode a
   concurrency model the two backends do not have in common.
3. **Zero cost to the shipped product.** A separate crate cannot regress the
   Postgres path; a core trait provably would touch it.
4. **Saying "no" stays free.** If the edge use case dies, the crate is deleted
   and core is untouched.

**Load-bearing constraint, restated:** single writer, single process, one
SQLite file. This is not an implementation gap to close later; it is the
assumption that makes `BEGIN IMMEDIATE` a valid substitute for SKIP LOCKED. If
multi-writer edge deployment ever becomes a requirement, this decision must be
re-opened, not extended. Issue #2948 keeps the constraint for each file.
Several plugin processes on one volume elect one writer for each file with
the `flock` of its lock file.

### Known capability losses

Multi-worker, and several writer processes on one file; per-key fleet
concurrency (#247); sticky routing (#235); poison-pill peer reclaim (#367);
sharding; and a cross-type
continue-as-new (same-type `continue_as_new` shipped in #2023) — each
**rejected loudly by name** at the command layer rather than silently
ignored. The management API shipped in #2941. External activities shipped in #2607. Local activities, cancellable timers, the
workflow mutex, `execution_timeout` and workflow retry shipped in #2029.
Child workflows and signal, cancel and await between runs shipped in #2026.
Worker sessions shipped in #2935.
The plugin processes on one volume wake each other through a watcher of
the control database since #2948. Polling stays the floor.
Activity execution is
**at-least-once** (a crash mid-body re-runs it on resume), so bodies must be
idempotent.

---

## Scoping the hub handoff

**Not built. Not designed. Scoped only**, so it is not built by accident.

Handing an edge-executed workflow to a Postgres hub raises three questions the
current design does not answer:

1. **`ExecutionId` shard semantics on an edge node.** `ExecutionId` encodes a
   shard in its first two bytes; the SQLite backend has no shard concept and
   mints ids the router resolves via the `UNENCODED` sentinel. An ingested
   history would need a shard assigned at ingest — which changes the id, which
   is the primary key the whole event log hangs off. Either ingest rewrites the
   id (and every reference to it) or the hub accepts foreign-shard ids. Neither
   is free.
2. **Conflict rules.** The uniqueness contract is `(workflow_name,
   workflow_id)` per shard. Two disconnected edge nodes can both start
   `order-42`. There is no merge semantics for two divergent event logs of the
   same logical workflow, and there should not be one invented casually —
   append-only histories do not merge.
3. **Replay fidelity on ingest.** A history is only safe to resume on the hub
   if the hub has a registered handler for that workflow type at a compatible
   version, and if every side effect the edge recorded is honoured verbatim.
   The cross-backend replay test proves the *format* is portable; it does not
   prove an arbitrary edge history is *resumable* on a given hub build. The
   ingest path would need the replay-canary treatment (#512) as an admission
   gate, plus a rule for the derived state (task rows, timers) that the event
   log does not carry.

A credible first cut would be **export-only**: ship terminal histories to the
hub for archival and analytics, with no resumption. That sidesteps all three
questions above and is a genuinely useful product on its own. Live handoff of
in-flight executions should be treated as a separate, larger design.

---

## Other embedded backends

**libSQL / Turso** is the strongest adjacent option: a SQLite fork that keeps
the file format and adds server-side replication, which is exactly the axis
this backend is weakest on. Because it is wire- and file-compatible, the
persistence layer would largely carry over; its embedded-replica model could
plausibly relax the single-writer constraint at the edge, and it is the first
thing to evaluate if multi-writer edge becomes a requirement. **DuckDB** is a
poor fit and should be declined: it is an OLAP engine optimised for columnar
scans, and harvest's workload is high-frequency small point writes and
row-level claims — the opposite. It would be interesting as an *analytics*
sink over exported histories, not as an execution store. **`sled`** and other
embedded KV stores would require reimplementing indexing and transactional
multi-table updates that SQLite provides for free, for no clear gain.

---

## Timebox and method

The spike was scoped as evidence-gathering, not productization: the
prototype was to be abandoned rather than polished once the four durability
scenarios passed. In practice it passed that bar and the recommendation was
acted on immediately, so the prototype was carried into
`autumn-harvest-sqlite` instead of being discarded — the outcome the timebox
was protecting against (indefinite polishing of throwaway code) did not
occur, but neither did the discipline of stopping at the evidence.

**The process lesson, recorded honestly:** the report should have preceded the
productization. The decision was sound and the evidence supports it, but
issue #966's own success metric — *"leadership can green-light or kill the
direction from the report alone"* — was not available to leadership at the
moment the direction was green-lit. For the next R&D spike, the written
deliverable should gate the productization issue, not trail it.

**Method.** The inventory was produced by grepping `crates/autumn-harvest/src/*.rs`
for eight precise mechanism tokens, then classified by hand. The detector is
deliberately narrow, because an inventory padded with false positives would
discredit the report as badly as one with holes:

- A bare `INTERVAL` matches Rust constants such as
  `DEFAULT_WORKER_POLL_INTERVAL`; a bare `diesel` matches the guardrail lint's
  own prose listing forbidden crates. Four modules (`effective_config`,
  `guardrail`, `history_export`, `wasm_activities`) match the loose detector
  and are correctly excluded by the precise one.
- Row locking is detected through the Diesel DSL (`.for_update()`) rather than
  the raw `FOR UPDATE` text. Matching the text would flag `mutex` twice — once
  for a doc comment reading "No `FOR UPDATE`" and once for a unit test
  asserting `!expr.contains("FOR UPDATE")` — i.e. it would report a module as
  coupled *because it documents that it is not*. The DSL set is also a
  superset of the modules issuing genuine raw-SQL row locks (`queue` and
  `timeout`, both of which also use the DSL), and it sidesteps
  `FOR UPDATE OF t SKIP LOCKED`, which a naive "`FOR UPDATE` not followed by
  `SKIP LOCKED`" rule misreads as a blocking lock.

The exact tokens live in `MECHANISMS` in the guard test and are the executable
definition of "Postgres-coupled" for this audit. The row-lock mechanism was
added after review; it is the reason five modules moved from (a) to (b), and
a worked example of why the guard re-derives the inventory from source instead
of trusting the prose.
