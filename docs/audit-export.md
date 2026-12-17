# Audit export to an external SIEM sink

Issue #953. Ships every management-API audit record off-box, to a sink you
run, with at-least-once delivery, visible lag, and a redrive path.

Harvest writes an audit record for every mutating management-API operation
(`docs/runbooks/audit-trail.md`). Those rows live **per shard, inside the same
Postgres databases they describe** — which is backwards for a compliance team:
an attacker (or a fat-fingered operator) with database access is the same
principal who can rewrite the record of what they did, and a SOC 2 / ISO 27001
audit asks where privileged-action logs ship and how you know none were lost.

This feature answers both. The design is a deliberate replay of the durable
completion-callback architecture (#605): a boxed async trait in core with no
HTTP client, a `reqwest` signed-webhook implementation in the plugin, a
two-transaction scanner that never holds a row lock across network I/O, and a
per-shard cursor that advances only on acknowledgement.

- **It is opt-in, and an unconfigured deployment pays nothing for it.** With no
  sink configured, no sequence is assigned, no cursor row is created, and the
  scanner returns before issuing a single query. The claim-scan index
  `harvest_audit_log_unexported_idx` does not exist either. Before issue #1667
  a migration always created it. It matched every row while `export_seq` stayed
  `NULL`, so each audit insert paid its maintenance cost (issue #1272). The
  exporter now builds the index on its first tick, with `CREATE INDEX
  CONCURRENTLY`, so audit inserts continue during the build. The build runs on
  a dedicated connection opened from the shard's notification database URL,
  never on a pooled one, so a pool of any size exports during the build. A
  migration drops the index from databases that never ran export. Databases
  with a cursor row keep it. Two cases cannot build: a worker with no
  notification URL for the shard, and a worker role that does not own
  `harvest_audit_log` (`CREATE INDEX` needs ownership; no `GRANT` confers
  it). A sharded worker needs a per-shard URL, because the global URL can
  point at another database. The exporter then logs the statement and, for a
  refused build, backs off for an hour. Run the statement once through the
  role that owns the table, such as the migration role. The logged statement
  names the schema that holds the worker's `harvest_audit_log`. The migration
  role can have another default `search_path`, so keep that schema in the
  statement. If an interrupted build left an invalid index, run `DROP INDEX
  CONCURRENTLY IF EXISTS <schema>.harvest_audit_log_unexported_idx` first, as
  its own statement. Do not transfer the table to the worker role. Export is
  correct without
  the index, only slower. Once export runs, the index size is bounded only
  while retention reclaims unexported rows. See "Retention interaction"
  below. Retention can never purge a decommission or reactivation record,
  exported or not.
- **It never touches workflow history.** No new `WorkflowEvent` variant, no
  replay-determinism impact. Audit rows are operational metadata; the exporter
  only reads them.

---

## Configuring it

The batteries-included path — a signed webhook your SIEM (or a collector in
front of it) receives:

```rust
use autumn_harvest::completion_callback::HostAllowlist;

let harvest = HarvestBuilder::new()
    .audit_export_allowlist(HostAllowlist::new().with_pattern("siem.example.com"))
    .audit_export_webhook("https://siem.example.com/harvest/audit")
    .audit_export_secret(std::env::var("HARVEST_AUDIT_HMAC")?)
    .build();
```

The allowlist is required, and HTTPS is required, for the same reason as
completion callbacks: the URL is validated at `try_build()` time and a
rejection **fails the build** rather than warning. An audit export that
silently never delivers is a compliance gap you would discover at audit time.
`audit_export_allow_http(true)` and `audit_export_allow_ip_literals(true)`
exist for local development; audit records name who acted on which tenant, so
shipping them in cleartext is itself a finding.

`audit_export_secret(...)` is **required** alongside a webhook, and its absence
fails the build too. HMAC-SHA256 accepts a zero-length key and produces a
well-formed signature, so an unconfigured secret does not yield a *missing*
`X-Harvest-Signature` — it yields one any third party can reproduce, which is
worse than none for a receiver that verifies it. A custom `AuditSink` may
authenticate however it likes (IAM, mTLS, a local file), so there the secret is
optional and its absence only warns.

Other knobs:

| Builder method | Default | Notes |
|---|---|---|
| `audit_export_batch_size(n)` | 500 | Records per batch, clamped to `[1, 5000]`. |
| `audit_export_backoff(b)` | 1s → 2s → 4s … capped at 60s | Capped exponential. **No attempt ceiling** — see below. |
| `audit_export_lease(d)` | 60s | How long one exporter holds a shard's cursor, **and** the timeout on the sink call. Set it above your sink's own request timeout. |
| `audit_export_secret(k)` | *(required for a webhook)* | HMAC key for `X-Harvest-Signature`. |
| `audit_export_sink(s)` | *(none)* | Your own `AuditSink`; takes precedence over the webhook. |

`HarvestBuilder::audit_export(config)` sets every option at once from one
`AuditExportBuilderConfig`. `HarvestPlugin::audit_export(config)` passes it
through, on both backends. On SQLite the plugin streams the audit rows of
the control file as shard `0` (issue #953). See
[the SQLite backend guide](sqlite-backend.md).

### Bringing your own sink

`AuditSink` lives in core and has no HTTP dependency, so a Kinesis writer, a
file appender, or an OTLP-logs bridge is a first-class implementation rather
than a fork:

```rust
use autumn_harvest::audit_export::{AuditBatch, AuditSink, SinkAttempt, SinkFuture};

struct KinesisSink { /* ... */ }

impl AuditSink for KinesisSink {
    fn deliver<'a>(&'a self, batch: &'a AuditBatch<'a>) -> SinkFuture<'a> {
        Box::pin(async move {
            // `batch.records` is the structured form; `batch.body` is the
            // canonical JSON-lines bytes core signed.
            match self.put_records(batch.records).await {
                Ok(()) => SinkAttempt::success(200),
                Err(e) => SinkAttempt::transport_error(e.to_string()),
            }
        })
    }
}
```

**A `success` return advances the cursor past those records.** Only return one
once the batch is durably accepted downstream.

> A direct core embedder (`HarvestBuilder::build()` → `into_worker_parts()`,
> without `autumn-harvest-plugin`) must use `audit_export_sink(...)`: core
> ships no HTTP client, so `audit_export_webhook(...)` alone has no transport
> on that path and logs a warning rather than silently doing nothing.

---

## The wire format

One POST per batch, `Content-Type: application/x-ndjson`, body is JSON lines —
one audit record per line, newline-terminated.

```
POST /harvest/audit
Content-Type: application/x-ndjson
X-Harvest-Signature: sha256=<hex HMAC-SHA256 of the exact body>
X-Harvest-Timestamp: 2026-08-31T04:11:07.881Z
X-Harvest-Audit-Shard: 0
X-Harvest-Audit-First-Seq: 4181
X-Harvest-Audit-Last-Seq: 4680

{"shard":0,"seq":4181,"id":"...","shard_id":0,"occurred_at":"2026-08-31T04:11:02.117Z","actor":"alice@example.com","operation":"workflow.cancel","target_type":"workflow","target_id":"exec-9f2…","route_or_command":"POST /workflows/{id}/cancel","request_id":null,"idempotency_key":null,"status":"succeeded","error_summary":null,"source":"api"}
{"shard":0,"seq":4182, …}
```

The signature is HMAC-SHA256 over the exact bytes of the body, in the same
`X-Harvest-Signature: sha256=<hex>` scheme as completion callbacks (#605) — a
receiver already verifying those can reuse the verification code unchanged.
Compare with a constant-time comparison.

> **The signature covers the body only.** `X-Harvest-Audit-Shard`,
> `-First-Seq`, `-Last-Seq`, and `X-Harvest-Timestamp` are unauthenticated
> routing and triage metadata. Read the authoritative `(shard, seq)` pair from
> each record **in the body**: deduplicating on the headers would mean
> deduplicating on attacker-controlled input, and a replay of a captured,
> validly-signed batch with a shifted range could mark a real range as
> already-seen — creating exactly the silent gap this feature exists to
> prevent.

Optional fields serialize as an explicit `null` rather than being omitted, so
a SIEM's schema inference sees a stable object shape across every batch.

Three fields are the exception: `chain_prev`, `chain_newest_before` and
`chain_hash` (issue #1838). They appear only on rows the audit hash chain
covers, and they are the last fields. The first chained row has no
`chain_newest_before`. A deployment without a chain key ships the same bytes as before. See
[The audit hash chain](#the-audit-hash-chain).

### Verifying completeness: `(shard, seq)`

`seq` is a **dense, strictly monotonic, per-shard** sequence. Per shard it
starts at 1 and increases by exactly 1 per record, so a receiver can do better
than gap *detection* — it can check contiguity:

- Deduplicate on `(shard, seq)`. Delivery is at-least-once, so the same pair
  can arrive more than once (a retry, a process death between the POST and the
  cursor write, or an operator redrive). Re-deliveries are **byte-identical**.
- Alert on a hole. A missing `seq` between two received ones means records did
  not reach you — either still in flight, or lost on your side.
- Do not compare sequences across shards. They are independent counters.

#### Why the sequence is assigned by the exporter

The obvious implementation — a `BIGSERIAL` on the audit table — is wrong twice
over, and both reasons are worth knowing if you are auditing this design:

1. **It would lose records.** A serial value is handed out *before* the
   transaction commits, so two concurrent audited operations can take 5 and 6
   and commit in the order 6, 5. An exporter with a `WHERE seq > cursor` cursor
   that shipped 6 first would skip 5 forever. (`occurred_at` has the same
   defect — it is transaction *start* time and can move backwards between
   concurrent inserts.)
2. **It would break under DR failover.** Logical replication does not replicate
   sequence values, so a promoted standby (`docs/cross-region-dr.md`) would
   re-issue sequence numbers it had already exported, corrupting your
   `(shard, seq)` accounting.

Instead the exporter stamps `harvest_audit_log.export_seq` on rows it can
actually *see* (`export_seq IS NULL`), under the per-shard cursor row lock. A
row that commits late is still `NULL` on the next tick and simply receives a
later sequence — skipping is not representable. The counter lives in
`harvest_audit_export_cursor`, ordinary replicated table data.

### Mapping to OTLP logs

The record is deliberately flat, for embedders bridging to an OpenTelemetry
collector:

| Field | OTLP log record |
|---|---|
| `occurred_at` | `timeUnixNano` / `timeObservedUnixNano` |
| `operation` | `body` (or `event.name`) |
| `status` | `severityText` — `"succeeded"` → `INFO`, `"failed"` → `ERROR`. **Lowercase on the wire**: these are the audit table's own values (`audit::STATUS_SUCCEEDED` / `STATUS_FAILED`), passed through verbatim. A receiver matching `"FAILED"` will silently classify every failed privileged action as `INFO`. |
| `error_summary` | `attributes["exception.message"]`. A few succeeded rows also use it as a summary: the ramp guard row (#1814) and the agent profile rows (#2374), such as `from v1 to v2`, and the refine policy rows (#2394), such as `revision 2: auto_adopt.parts +["system"] -[]`. A policy row lists the settings that widen the gate first, and marks a cut summary with its revision. Map it by `status`. |
| `shard_id` | `attributes["harvest.shard.id"]` — the shard the **operation acted on**, and the one a correlation should key off |
| `shard` | `attributes["harvest.audit.source_shard"]` — the shard whose **database this record was read from**. Together with `seq` it is the dedup and gap-detection key, *not* an operation attribute |
| `seq` | `attributes["harvest.audit.seq"]` |
| `id` | `attributes["harvest.audit.id"]` |
| `chain_prev`, `chain_newest_before`, `chain_hash` | `attributes["harvest.audit.chain_prev"]`, `attributes["harvest.audit.chain_newest_before"]`, `attributes["harvest.audit.chain_hash"]`, when present |
| `actor`, `target_type`, `target_id`, `route_or_command`, `request_id`, `idempotency_key`, `source` | `attributes["harvest.audit.<field>"]` |

**`shard` and `shard_id` are different things and both are exported.** They
normally agree, but a control-plane mutation writes its audit row on the
default shard while naming the shard it acted on, so `shard` is `0` and
`shard_id` is the target. A bridge that maps `shard` to `harvest.shard.id` will
attribute those actions to the wrong shard — quietly, since every
single-shard-per-operation record still looks right. `shard_id` is `null` for
an operation that names no shard.

Vendor-specific integrations (Splunk HEC, Datadog intake) are embedder glue on
top of this surface, not engine features.

### The audit hash chain

The chain is optional (issue #1838). It makes the rows in the database
tamper-evident. Turn it on with a key of 32 bytes or more:

```rust,ignore
HarvestBuilder::new()
    .audit_export_webhook("https://siem.example.com/harvest/audit")
    .audit_export_secret(webhook_secret)
    .audit_export_chain_key(chain_key)
```

The exporter stamps the chain when it assigns `seq`. Each row then holds
three values:

- `chain_prev`: the link the chain held before this row, 32 bytes. Normally
  that is the `chain_hash` of the row with the previous `seq`. The first
  chained row uses 32 zero bytes.
- `chain_newest_before`: the newest `occurred_at` of every row chained before
  this one. It is absent on the first chained row.
- `chain_hash`: `HMAC-SHA256(key, "harvest-audit-chain-v1" || chain_prev ||
  newest || canonical row)`, 32 bytes. `newest` is `chain_newest_before`,
  encoded as one canonical field.

The canonical row is these fields, in this order: `shard`, `seq`, `id`,
`shard_id`, `occurred_at`, `actor`, `operation`, `target_type`, `target_id`,
`route_or_command`, `request_id`, `idempotency_key`, `status`,
`error_summary`, `source`. Each field is a big-endian `u32` byte length, then
its UTF-8 text. An absent field is the length `0xFFFFFFFF` with no text.
Numbers are decimal. `id` is the hyphenated lowercase UUID. `occurred_at` is
RFC 3339 in UTC with exactly six fractional digits, for example
`2026-08-31T04:11:02.117000Z`.

The cursor also holds a keyed checkpoint: the first chained `seq`, the newest
chained `seq`, its link and the newest `occurred_at` of the chain. An HMAC
under the chain key covers all four. A database writer without the key cannot move it. So the
verifier finds stripped links and a deleted tail.

The exporter extends the chain only from a checkpoint that its key accepts,
and only when its head is the newest sequenced row.
If the checkpoint is missing, does not verify or lags, and rows are chained,
the exporter does not stamp. New rows then stay unchained, and it logs an error.
So a writer cannot move the head and have the exporter sign it. To recover,
see **Re-anchor** below.

Keep the key out of the database. A writer without the key cannot forge a
link or the checkpoint, so an edit shows. A process that holds the key can
forge both. The chain protects against database-level tampering, not a
compromised Harvest process.

**Set the key on every exporter.** Every process that runs audit export must
run this release and hold the same key. An exporter without the key sequences
rows without links, and the verifier reports them as `Unchained`. An exporter
with another key does not accept the checkpoint, so its rows are `Unchained`
too. In a rolling upgrade, set the key after the whole fleet runs this
release.

**Verify it.** Call `audit_chain::verify_shard_chain(conn, shard, &key)`, or
`verify_shard_chain_with` with a `ChainVerifyOptions`. The verifier reads the
cursor first. It then reads the rows up to the cursor's `last_assigned_seq` in
short queries, so it holds no long snapshot. It returns a `ChainReport`:

| Finding | Meaning |
|---|---|
| `Tampered` | The row does not match its own `chain_hash`. Its content changed. |
| `LinkMismatch` | `chain_prev` or `chain_newest_before` does not match the row before it. |
| `Unchained` | A row at or after the chain start has no hash. |
| `Gap` | Sequence numbers are missing. Rows were deleted. |
| `HeadMismatch` | The newest chained row is not the checkpoint head. The newest rows were deleted, or their links were removed. |
| `CheckpointMissing` | Chained rows exist, but the cursor has no signed checkpoint. Someone rebuilt or edited the cursor. The exporter stops the chain until you re-anchor. |
| `CheckpointInvalid` | The checkpoint MAC does not verify, or only some checkpoint columns are set. Someone edited the cursor, or you passed the wrong key. |
| `KnownLinkUnverifiable` | Retention purged the `known_head` row and its successor. Nothing can prove the link. Refresh `known_head` on every run. |
| `SharedDatabase` | Another shard's live export cursor is in this database. Two cursors share the `export_seq` space, so the chain is off here. |
| `CheckpointBehindCursor` | The checkpoint head is behind the cursor's `last_assigned_seq`. Rows were sequenced without a link. Re-anchor the shard. |
| `CursorBehindCheckpoint` | The checkpoint head is past the cursor's `last_assigned_seq`. Someone lowered the cursor. Retention never does. |
| `RolledBack` | The chain ends before the `known_head`. Someone restored an older state of the table and the cursor. |
| `KnownLinkMismatch` | The row at the `known_head` sequence has another link, or, after retention purged that row, its successor does not name it. Someone replaced the chain after a rollback. |

Rows sequenced before you set the key are an `unchained_prefix`, not a
finding. `last_seq` and `last_hash` name the newest link. Compare them with
the SIEM copy.

**Keep the newest link outside the database.** A signed checkpoint proves
that the key signed it, not that it is the newest one. A writer can save the
table and the cursor, and restore them later. The database then looks
intact. To detect that, store `last_seq` and `last_hash` from each report
outside the database, or take them from the SIEM copy. Pass them as
`ChainVerifyOptions::known_head` on the next run. The verifier then reports
`RolledBack` or `KnownLinkMismatch`. Refresh the stored link on every run.
Once retention purges the known row and its successor, the check has nothing
to compare.

**Retention.** Retention deletes old rows, so it leaves gaps. It keeps some
old rows, such as the `audit_export.decommission` and
`audit_export.reactivate` records. Set `retention_cutoff` in
`ChainVerifyOptions` to `now - audit_retention_days`. A gap then goes to
`retention_gaps`, not to `findings`, when the row after it has a verified
`chain_newest_before` older than the cutoff plus one hour. That value proves
that every row before it, the missing rows too, was old. The ages of the
surviving rows prove nothing, because a late commit can carry an old
`occurred_at`. A missing tail counts as retention only when the checkpoint's
newest time is that old too.

**Key rotation.** Rotate in two steps, so that each exporter accepts the
checkpoint that any other exporter signed:

1. On every exporter, add the new key with
   `HarvestBuilder::audit_export_chain_accept_key`. Keep the old key active.
2. On every exporter, make the new key active with `audit_export_chain_key`.
   Keep the old key as an accept key until each shard has a new checkpoint.

The exporter signs only with the active key. To verify, pass the old and the
new key in `ChainVerifyOptions::keys`. A link or a checkpoint may verify under
any key in that list.

**Re-anchor.** After a cursor rebuild or a checkpoint finding, the exporter
leaves new rows unchained. First compare the chain with the SIEM copy. Then
call `audit_chain::reanchor_shard_chain(conn, shard, &key)`. It never changes
a row that has a `seq`, because that row may already be exported, and a
redrive must send the same bytes. It signs a new, empty checkpoint that
starts after `last_assigned_seq`. The next export tick chains from there. The
verifier then counts the rows before the new start as `unchained_prefix` and
does not check them. The SIEM copy covers them.

**Verify from the SIEM.** A SIEM that holds the key can also verify the chain.
Each chained record carries `chain_prev`, `chain_newest_before` and
`chain_hash`. Build the canonical fields from the parsed record, not from the
JSON text. The JSON writes a time with as few fractional digits as it needs.
The canonical encoding always uses six digits. Then check that the HMAC of
`chain_prev`, `chain_newest_before` and the canonical row equals
`chain_hash`.

**Limits.**

- The chain covers a row from the moment the exporter sequences it. Before
  that, nothing protects the row. A database writer can change or delete it
  between its insert and the next export tick, and nothing detects that. The
  SIEM has no copy yet, and a deleted row never gets a `seq`, so it leaves no
  gap. A short export interval keeps the window small.
- Rows sequenced before you set the key stay unchained. If you remove the key,
  later rows are unchained, and the verifier flags them. When you set the key
  again, the exporter does not extend the chain over those rows. Re-anchor
  the shard to chain them.
- A writer who removes every link and the whole checkpoint leaves a table that
  looks unchained. A writer can also delete rows that every row chained before
  them shows are within one hour of the retention cutoff. Retention deletes
  those rows within the hour anyway. Only the SIEM copy detects these cases.
- Without a `known_head`, the verifier cannot detect a restored older state
  of the table and the cursor.
- The chain needs one exporting shard per database. When two logical shards
  share a database, as in a pre-split staging rollout, the exporter does not
  stamp the chain, and the verifier reports `SharedDatabase`. Each row records
  the shard that made its links, in `chain_shard`. Another shard exports the
  row without the chain fields.
- After a re-anchor, the verifier does not check the rows before the new
  start. It hides any change to them. Compare with the SIEM copy before you
  re-anchor.
- Each sequenced row is written twice: once for `export_seq`, once for the
  chain columns. This cost applies only when you set a chain key.

---

## Delivery semantics

**At-least-once, and it never gives up.** Unlike a completion callback, an
audit record has no dead-letter path: the export *is* the compliance artifact,
so a failing sink backs off (capped exponential) and retries forever, and the
cursor is held exactly where it was. A non-2xx response, a transport error, or
a 3xx (redirects are never followed — an allowlisted host answering with a
pointer at an internal address must not be chased) all mean "not delivered".

The delivery loop is three phases, and the separation is the point:

1. **Claim** (one transaction): take the shard's cursor row lock, stamp
   sequences on newly-visible audit rows, load the batch above the cursor, bump
   the claim epoch, take a lease. Commits before any network call.
2. **Deliver** (no transaction, no locks): hand the batch to the sink.
3. **Acknowledge** (one transaction): on a 2xx, advance the cursor to the
   batch's highest sequence. On anything else, write the backoff and **leave
   the cursor alone**.

Every acknowledgement is guarded on the claim epoch, so an attempt whose sink
call outlived its lease — and whose batch a later claim already re-delivered —
cannot apply a stale outcome over a fresher one, and a redrive that lands
mid-flight cannot be silently undone.

The exporter runs on its own dedicated task, one per assigned shard
(`spawn_audit_export_checker_for_shard`, issue #1269). It previously rode
`enforce_timeouts_once`'s cadence and connection, so a slow sink delayed
every other resident of that loop, and a one-connection shard pool could
never export at all: the export call needed a second connection from the
pool while the checker already held the first.

Splitting it out ends that permanent deadlock, and the task's own
connection handling (`export_once_via_pool`) closes the follow-on gap a
later review round found: it checks a connection out for the claim, releases
it, delivers with no connection held at all, then checks one out again for
the acknowledgement. A slow or hung sink therefore never occupies a
one-connection shard pool during delivery, so it cannot delay the timeout
checker either.

### Retention interaction

`purge_old_audit_records` will **never** delete a record the exporter has not
shipped, even one past the retention window. A sweep that removed an unexported
row would be a silent compliance gap — gone from the database *and* absent from
the SIEM, with nothing anywhere to show it was lost.

That guard only matters once the purge actually runs at all. It needs
`audit_retention_days > 0` and `dry_run` set to false; either one unmet
means no sweep touches `harvest_audit_log`, unexported row or not (issue
#1272).

Given the purge runs, the guard applies when any of three signals says an
exporter still owes this shard records — but the first two are not simply
OR'd together. **A shard's own cursor row, once it exists, is
authoritative**, retired or not (issue #1273):

- **A live (non-retired) cursor row exists for the shard.** Durable, shared
  state, so it works when retention and export run in **different
  processes** — a split web/worker deployment where only the worker
  configures the sink would otherwise have the web app's retention sweep
  delete rows the worker still owes.
- **No cursor row exists yet at all, and a sink is configured in the
  sweeping process.** Covers the window before the exporter's first tick on
  a shard has created the cursor row at all (freshly enabled, newly added to
  the fleet, or a shard whose pool has been failing). A **retired** cursor
  row falls into neither of the first two cases, so it protects nothing —
  regardless of whether a sink happens to be configured for the rest of the
  fleet. That is what makes decommissioning a shard actually free its own
  backlog: the shard's own `retired_at` decides, not the process-wide "is
  any sink configured anywhere" signal.
- **`RetentionConfig::protect_unexported_audit` is `true`.** Unlike
  `is_configured()`, this signal is unconditionally sufficient on its own,
  and does keep overriding a shard's own retired cursor — see below for why
  the two are not held to the same rule. It covers a gap the
  first two signals share (issue #1266). In a split web/worker deployment, the
  process running retention may have no sink and no cursor row at the same
  time. This happens before the worker's first successful tick on a shard —
  a fresh enablement, a newly added shard, or a shard being re-enabled after
  decommission all have this same gap. Neither of the first two signals can
  close that window alone. Both need the worker to have reached the shard at
  least once. Set this flag the same way on every process in the deployment.
  This closes the window from the moment export is configured, not from the
  moment it first succeeds.

  ```rust
  autumn_harvest::retention::RetentionConfig::default()
      .with_audit_retention_days(90)
      .with_protect_unexported_audit(true);
  ```

  Two cheaper fixes were considered and rejected. Seeding the cursor row in a
  migration cannot work: a shard's own database does not know its own shard
  id, which is the same reason `ensure_cursor_row` provisions it lazily
  instead (see `harvest_shard_generation`'s migration, issue #954, for the
  identical argument). Having the retention process create the row itself
  cannot work either: that process does not know whether an exporter is
  coming, which is exactly the information this flag supplies instead.

  This flag overrides a retired cursor too, unlike `is_configured` (issue
  #1266, reconciled with #1273 below). An earlier draft scoped it to "no
  cursor row at all" instead, which reopened the exact re-enablement window
  it exists to close. See "Retiring audit export on a shard" below for the
  cost this brings.

  A fleet has more than one shard, and this flag would otherwise apply to
  all of them at once. Decommissioning shard A must resume purging there.
  Turning the flag off fleet-wide to do that would also strip protection
  from shard B, still mid-bootstrap on the same sweep. Exempt shard A
  instead:

  ```rust
  autumn_harvest::retention::RetentionConfig::default()
      .with_audit_retention_days(90)
      .with_protect_unexported_audit(true)
      .excluding_shard_from_protect_unexported_audit(shard_a);
  ```

  Shard A resumes purging. Every other shard, including a genuinely
  bootstrapping shard B, stays protected.

  A pre-split staging deployment can back two logical shards with one
  physical pool. The sweep detects this on its own and combines their
  decisions conservatively — protecting the shared pool whenever any
  aliased shard wants protection — so exempting shard A never
  accidentally strips shard B's protection just because they share a
  database. No operator action is needed for this case.

  The per-row pending check also needs to know which shard ids share the
  pool, not only the combined decision. A row already acknowledged by
  one colocated shard is not acknowledged by another that has not
  ticked yet and so has no cursor row there at all.
  `purge_old_audit_records` takes this as `colocated_shard_ids`, matched
  by identity rather than counted — a decommissioned shard's cursor row
  is retired, never deleted, so a shard removed from the fleet entirely
  can leave a row behind that would make a mere count look complete. The
  list names every shard sharing the pool except one an operator has
  explicitly exempted. That is not the same list as "shards that
  currently want protection": when the flag is unset fleet-wide (the
  common case), no shard wants protection today, yet every shard's
  cursor still matters exactly as it did before the flag existed, so all
  of them belong in the list. An exempted shard that never ticks has no
  cursor row of its own by design, and naming it anyway would block
  purging rows a still-protected, colocated shard has genuinely
  acknowledged. Only its explicit exemption removes it. The sweep
  sources the list from the same `ShardedDbPool::pool_groups()` call
  that computes the combined decision, so this needs no separate
  operator action either.

  The acknowledgment check itself is scoped the same way: a colocated
  shard's `last_acked_seq` only protects rows once that shard's id
  appears in `colocated_shard_ids`. A shard excluded from the list keeps
  its last cursor row, frozen at whatever it last acknowledged before
  decommissioning, and that stale row must not go on shielding rows a
  still-relevant, colocated shard has already fully acknowledged.

  That exclusion cuts both ways, though (a Codex review finding on this
  fix, issue #1266). `excluding_shard_from_protect_unexported_audit`'s own
  guidance is to call it "for a shard being decommissioned", but the
  config change and the actual `decommission_cursor` call are two
  separate steps that need not land atomically. The moment the exemption
  is configured, the shard drops out of `colocated_shard_ids` — before
  `decommission_cursor` has necessarily run. A sweep landing in that
  window must still see the exempted shard's own cursor, if it is still
  live, protecting rows that shard has not yet acknowledged.
  `purge_old_audit_records` takes a fourth argument,
  `exempted_shard_ids`, naming exactly those shards, and keeps
  consulting each one's cursor for this purpose until
  `decommission_cursor` actually retires it — the moment the exemption
  is meant to take effect.

  A shard still named in `colocated_shard_ids` — the default policy
  never excludes anyone — can also be decommissioned, and its retired
  cursor's stale ack is ignored the same way, but only while
  `protect_unexported_audit` is not itself protecting this pool group.
  `decommission_cursor`'s own guarantee is that retiring a cursor "is
  precisely what lets retention purge" that shard's rows; without this,
  a decommissioned shard's frozen ack would block a still-active
  colocated shard's rows forever, since a retired cursor row is never
  deleted. Gating this on `protect_unexported_audit` alone, not
  `is_configured()`, preserves the flag's guarantee for a shard
  mid-re-enablement: an operator who keeps the flag protecting this
  group through a decommission-then-resume transition still sees the
  re-enabling shard's retired cursor treated as pending, until the
  operator also unsets the flag (or the shard is reactivated, see
  below). `is_configured()` does not carry the same override, matching
  its narrower role above (issue #1273): it is a process-wide boolean
  with no notion of which shard's sink it actually reflects, so it
  cannot be trusted to mean "this specific shard is being re-enabled" —
  only the explicit, per-shard-scoped flag can. An operator re-enabling
  a specific shard sets `protect_unexported_audit` for it (with
  `excluding_shard_from_protect_unexported_audit` covering every other
  shard already resolved), or calls `reactivate_cursor` directly.

  Detection covers both ways a fleet builds a `ShardedDbPool`.
  `ShardedDbPool::from_map` can receive one cloned `Pool` under two shard
  IDs; the sweep groups these by pool identity. `ShardedDbPool::from_dsns`
  builds a separate `Pool` per entry even for two connection strings that
  reach one database, so identity alone cannot see the alias; the sweep
  groups these by a canonical form of the DSN instead (host, port, path,
  and the `options` query parameter, ignoring everything else including
  credentials), compared before the DSN is consumed into a pool. The
  canonical form is parsed with `tokio_postgres::Config`, the exact
  parser `diesel_async` hands the DSN to at connect time — the same
  choice `backup_verify/dsn.rs`'s `parse_dsn_identity` makes, since `url::Url`
  disagrees with it on percent-decoding, on `?dbname=`/`?host=`/`?port=`/
  `?hostaddr=` overrides, and on comma-separated multi-host DSNs.
  Only a `search_path` setting is extracted from `options` (`options`
  itself can carry `-c search_path=...`, `-csearch_path=...`, or
  PostgreSQL's long-form `--search_path=...`, all three recognized, but
  also any other GUC an operator sets, so the whole string is not kept).
  The GUC name is matched case-insensitively in all three spellings,
  since PostgreSQL parameter names are: `SEARCH_PATH=shared` sets the
  identical GUC as `search_path=shared`. The long form also normalizes
  a hyphen to an underscore in the name before matching, the same way
  Postgres maps a `--long-option` to its GUC, so `--search-path=shared`
  sets the identical GUC as `--search_path=shared`.
  Postgres applies repeated `-c` flags in order, so
  a later `-c search_path=...` overrides an earlier one; the extraction
  keeps only the last occurrence, matching that sequential-`SET`
  semantic rather than the first or a concatenation. `search_path` picks
  which schema a query resolves against — two DSNs differing only there
  must stay in separate groups, and two DSNs whose last `search_path`
  setting agrees must stay in one even if an earlier, overridden setting
  differs. Splitting `options` into arguments honors libpq's own
  escaping: a backslash before any other character — not only
  whitespace — is consumed by `pg_split_opts`, which removes it
  unconditionally before the value ever reaches `SplitIdentifierString`,
  so `public\,public` reaches the server the same as `public,public`.
  Keeping the value from being truncated at an escaped space or tab
  falls out of this same general rule. Splitting itself tests for
  whitespace the way `pg_split_opts` does: `isspace()`, byte-at-a-time
  in the `"C"` locale, which recognizes only six ASCII characters (a
  Codex review finding, issue #1266). Rust's own `char::is_whitespace`
  follows Unicode's broader `White_Space` property instead, matching a
  no-break space and several other codepoints Postgres does not treat
  as a separator here — using it would split an unquoted schema name
  containing one of those into two tokens, silently truncating the
  extracted value to everything before it. The extracted value is then
  parsed as a
  Postgres identifier list, the same grammar `SplitIdentifierString`
  uses for `search_path` server-side: comma-separated, with
  insignificant whitespace around each name (the identical six-character
  ASCII set, matching `SplitIdentifierString`'s own `scanner_isspace`,
  not Unicode whitespace either), an unquoted name folded to
  lowercase, and a double-quoted name kept verbatim — case, embedded
  commas, embedded spaces, and all, with `""` inside one read as a
  literal quote. `tenant,public` and `tenant, public` compare equal, and
  `PUBLIC` collapses with `public`, but a quoted `"tenant, one"` (one
  schema) never collapses with the two unquoted schemas `tenant` and
  `one`. Each parsed name, quoted or not, is then truncated to
  Postgres's identifier length limit (`NAMEDATALEN` minus one, 63
  bytes), matching what `SplitIdentifierString` itself does — two
  names sharing their first 63 bytes store as the identical name and
  must key the same. A value that does not fit this grammar is
  compared unparsed, the conservative fallback. Each parsed name is
  escaped before the
  names are rejoined into the key, quoting its own backslashes and
  commas: joining with a bare comma would let a quoted name's own
  embedded comma read back as a name boundary, so the one name
  `tenant,one` and the two names `tenant` and `one` would otherwise join
  to the identical string. `pg_catalog` is inserted at the front of the
  parsed list when it is not already named: Postgres always searches
  `pg_catalog` first when it is omitted, so `public` and
  `pg_catalog,public` resolve an unqualified relation identically and
  must key the same, while `public,pg_catalog` (an explicit, trailing
  `pg_catalog`) names a genuinely different order and stays distinct.
  `pg_temp`, the session's temporary-object schema, is inserted the
  same way but ahead of `pg_catalog`, matching Postgres's own
  precedence when both are implicit. A repeated name is then dropped,
  keeping only its first occurrence:
  `public` and `public,public` search the identical schema in the
  identical order, so a later repeat changes nothing about where a
  relation resolves.
  Every other query parameter (`application_name`, `sslmode`, and so on)
  is dropped, since none of them changes which relation a query resolves
  against — except `host`, `hostaddr`, and `port`: a Unix-socket DSN
  carries its real endpoint there rather than in the URI authority
  (`postgresql:///harvest?host=%2Frun%2Fpg`), so the key falls back to
  them when the authority host is empty. `hostaddr` wins over `host`
  outright whenever it is given at all, matching `backup_verify/dsn.rs`'s
  `parse_dsn_identity`: it pins the actual TCP destination, so two DSNs
  sharing one stay one pool however differently each spells the
  hostname. This holds even when `host` is itself a numeric address: an
  explicit `hostaddr` alone decides the destination, so a differing
  numeric `host` is discarded rather than folded in alongside it. A
  resolved host is lowercased only when it does not start
  with `/`: a DNS name is case-insensitive, but a Unix-socket path is a
  case-sensitive filesystem path (`/run/PG-A` and `/run/pg-a` name
  different sockets). `tokio_postgres` reports a `/`-prefixed `host`
  value through its own `Unix` variant only on a `cfg(unix)` build; on
  every other target it reports the identical string through the plain
  `Tcp` variant instead, since upstream gates the `Unix` variant the same
  way. The case-sensitive rule is applied in both arms for exactly this
  reason. Skipping the `Tcp` arm would let a Windows-built binary
  lowercase and collapse two DSNs that a Unix-built binary, given the
  same input, keeps distinct. A DSN with no path is not treated as naming no
  database, since libpq defaults an omitted `dbname` to the connecting
  username — the key uses the username only in that case, never when a
  path is present.

  Four gaps are accepted rather than chased further. A host alias (two
  hostnames resolving to one address) needs a live connection to detect
  and is left undetected. A role's own `search_path` set server-side with
  `ALTER ROLE ... SET search_path` is invisible in the DSN, and not fully
  covered by keeping the username, since the same role name can be
  granted identical or different search paths across environments — two
  DSNs for one database under different usernames are also a documented
  topology (`harvest shard rebalance`, issue #964), so treating different
  usernames as different pools was rejected as reopening a worse bug. A
  multi-host DSN's hosts and ports are sorted and deduplicated
  independently rather than paired positionally, so two DSNs that pair
  the same hosts and ports differently can compare equal even though they
  name different endpoints; `from_dsns` is built for one host per shard
  entry, where this never arises, and getting it wrong skips a purge
  rather than causing a premature one, so it is left for whoever first
  needs multi-host entries to fix. Two different `search_path` orders can
  also resolve one unqualified relation to the identical schema when the
  earlier-searched schemas in one order simply do not define that
  relation — `tenant_a,public` and `tenant_b,public` both resolve
  `harvest_audit_log` from `public` whenever neither tenant schema
  defines its own copy. Unlike the other three gaps, this one is not
  conservative: two aliases of one physical table can compare as
  distinct pools, the same under-merging risk this key exists to close
  elsewhere. Detecting it needs to know what each named schema actually
  contains, a live catalog lookup rather than a fact the DSN text
  carries, so it is out of reach for the same reason as the host alias
  gap: building a pool must stay a pure, local operation with no network
  access.

  The remaining cost is operational, not architectural: an operator must
  remember to set the flag on every process, including ones added later.
  Forgetting it only reopens the original bootstrap window; it never causes
  data loss beyond that.

  This is no longer a gap once a shard's own cursor is retired (issue
  #1273): decommissioning shard A now resumes purging there regardless of
  whether some other colocated shard's sink stays configured in the same
  process, since `is_configured()` no longer overrides a specific shard's
  own retirement outside the zero-cursor bootstrap case above. Exempting
  shard A from `protect_unexported_audit` and calling `decommission_cursor`
  is what actually resumes its purging; a lingering `is_configured()`
  elsewhere in the process no longer stands in the way.

The guard is deliberately **not** time-based. An earlier revision expired it 24
hours after the exporter's last heartbeat, so a long worker outage lifted it. A
timeout cannot distinguish "export was intentionally removed" from "the worker
has been down since Friday", and it resolves that ambiguity by deleting audit
records during exactly the outage where they matter most.

One pair of records is exempt from the guard entirely: `audit_export.decommission`
and `audit_export.reactivate` rows are never purged, on any shard, live or
retired (issue #1273). These describe the audit-export system's own lifecycle
controls, and the shard a decommission targets can never export its own
record about itself — see "Retiring and reactivating" below.

### Retiring and reactivating audit export on a shard

Because the guard never expires on its own, turning export off is an explicit,
audited operator action (issue #1273):

```bash
curl -X POST https://app.example.com/api/harvest/admin/audit-export/decommission \
  -H 'Content-Type: application/json' \
  -d '{"shard": 0}'
```

This marks the cursor **retired**; the row itself is never deleted, because its
`last_assigned_seq` has to outlive the audit rows. A retired cursor is inert:
retention ignores it, a redrive against that shard is refused with `404` rather
than reporting a rewind whose records nothing will ship, the status route
reports `delivery_state: "RETIRED"` with a zero backlog, and any delivery still
in flight is invalidated — retiring bumps the cursor's `claim_epoch`, so an
attempt claimed beforehand can no longer apply its outcome afterwards. Retiring
is what tells retention that nothing owes this shard records any more, so the
next sweep purges its aged audit rows normally. Do this only once you accept
that any records the shard had not yet shipped will never reach the SIEM.

**The decommission is itself audited** (`audit_export.decommission`), in the
same one-transaction-one-connection shape as a redrive: an
applied-but-unaudited retirement is not representable. A shard already
retired, or never configured, changes nothing but is still audited — the
answer to "who asked to give up this compliance window" cannot depend on
whether the request happened to be the first one.

The primary record above lands on the shard whose own exporter this call
just stopped, so it can never reach the SIEM from there — and in a
single-shard deployment that shard is the only one there is. What makes the
guarantee hold anyway: `purge_old_audit_records` never purges an
`audit_export.decommission` or `.reactivate` record, on any shard, live or
retired. That record is permanent — a durability guarantee, not an export
one. A genuine retirement additionally writes a second, best-effort audit
record on a different, still-exporting default shard, for an actual chance
at reaching the SIEM; a failure there is logged and does not fail the
request, since the permanent record already satisfies the compliance
contract on its own.

Stopping the exporter alone does **not** restore purging — the guard keys on
the cursor row, not on the sweeping process's sink configuration, which is what
makes it safe across a split web/worker deployment. Both steps are required.
Where `RetentionConfig::protect_unexported_audit` also covers this shard on
the sweeping process, it is a third thing to clear: purging does not resume
for a decommissioned shard while any of the three signals still holds. Add
the shard to the exempt set rather than disabling the flag fleet-wide, or
every other shard loses its bootstrap protection too.

Resuming export is the sibling route:

```bash
curl -X POST https://app.example.com/api/harvest/admin/audit-export/reactivate \
  -H 'Content-Type: application/json' \
  -d '{"shard": 0}'
```

This is safe: it resumes from the preserved `last_assigned_seq`, so new
records continue the sequence instead of re-issuing numbers that already name
different records — which a receiver deduping on `(shard, seq)`, exactly as
this document instructs it to, would silently discard. This holds even when
retention purged every stamped row in the meantime, which is why the cursor is
retired rather than deleted. Records purged while retired are gone and are not
re-delivered.

Reactivation used to be an implicit side effect of the exporter's next scanner
tick, which had two problems (issue #1273): a scanner tick already under way
when an operator decommissioned a shard could un-retire it moments later with
no coordination, silently undoing the operator's decision; and resuming export
had no audit trail of its own, same as decommissioning did not. Reactivation
is now this dedicated, audited route, and `ensure_cursor_row` never clears
`retired_at` under any circumstance — the only way from `RETIRED` back to live
is this call.

Until then, a sink left down indefinitely lets the audit table grow past its
retention window. That is the deliberate trade — unbounded growth is loud
(`harvest.audit.export_lag`, the `last_error` on `GET /admin/audit-export`),
bounded by the genuine unexported backlog rather than the whole table
(fully-acknowledged records are purged on the normal schedule), and reversible.
Deleted audit records are not.

With export inactive by both signals the guard is skipped entirely and the
purge is byte-identical to its pre-#953 behaviour.

The trade is that a sink that is down indefinitely lets the audit table grow
past its retention window. That is deliberate: dropping a privileged-action log
to reclaim disk is not a decision the engine gets to make for you. Alert on
`harvest.audit.export_lag` (below) and it will not surprise you — see
`docs/runbooks/harvest-alerts.md#harvest_audit_export_lag_high`.

---

## Observability

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `harvest.audit.export_lag` | Gauge (seconds) | `shard` | Age of the **oldest** audit record the sink has not acknowledged. `0` means fully caught up. |
| `harvest.audit.export_observed` | Gauge (0/1) | `shard` | `1` when the exporter could read this shard's cursor and lag this tick, `0` when it could not (issue #1268). See below. |
| `harvest.audit.exported` | Counter | `shard` | Records acknowledged, counted only after the cursor advanced. |

All three are labelled `{shard}` only. The audit `actor`, `operation`, and
`target_id` are deliberately never labels — they are unbounded, user-supplied,
and tenant-identifying (ADR-0001 §7).

> **Why a separate availability gauge.** `harvest.audit.export_lag` is
> written only on a successful observation. A shard the exporter cannot
> reach — a connection it cannot acquire, a failing cursor read, a failing
> lag query — leaves the lag gauge exactly where it last was, commonly `0`.
> Prometheus then reports neither a high value nor an absent series while
> that shard goes unexported. `harvest.audit.export_observed` is emitted on
> every tick that reaches a shard, success or failure, so it stays alertable
> exactly when the lag gauge cannot.

> **Why oldest, not newest.** Under sustained mutating load a stuck exporter
> always has a brand-new unexported record, so a lag defined against the
> *newest* unexported record would read ≈0 during exactly the outage you need
> to see. The oldest-record age is the one an SLO like "export lag < 30s p99"
> can actually be measured against.

> **A bounded precision limit (issue #1271).** `occurred_at` is transaction
> start time. A long transaction can commit, and so become visible to the
> exporter, after a shorter one that started later. The gauge finds the
> true oldest pending record within the lowest `EXPORT_LAG_LOOKBACK_ROWS`
> (1000) pending sequences. Skew beyond that many rows is not reflected.
> `GET /admin/audit-export` runs the unbounded, exact query instead — use
> it to confirm a reading this gauge cannot fully resolve.

The gauge is emitted on **every** exporter tick, including ticks that deliver
nothing — the signal must not go stale precisely when delivery has stopped.

> **Disabled export (issue #1506).** A runtime rebuilt with no sink stops
> exporting. Each export tick then sets `export_observed` to `0` for each shard
> it serves, until a sink is configured again. `export_lag` keeps its last
> value. A process that never configured export emits no new series. Set the
> config only through `set_global_audit_export_config`. A deliberate disable
> fires `harvest_audit_export_unobservable`, so silence that alert for the
> process.

A suggested alert: `harvest_audit_export_lag > 300` for 10 minutes. Sustained
lag means privileged-action logs are not reaching the SIEM. Nothing is lost —
the cursor is held rather than advanced — but the window during which a
compromise would be invisible is growing.

A second suggested alert: `harvest_audit_export_observed == 0` for 10 minutes.
This catches the case the lag threshold cannot: an exporter that is alive but
cannot see a shard at all. See
`docs/runbooks/harvest-alerts.md#harvest_audit_export_unobservable`.

### `GET /admin/audit-export`

Read-only, admin-gated, cross-shard.

```json
{
  "sink_configured": true,
  "shards": [
    {
      "shard": 0,
      "cursor_seq": 4680,
      "last_assigned_seq": 4712,
      "pending_records": 32,
      "lag_seconds": 1.8,
      "delivery_state": "IDLE",
      "consecutive_failures": 0,
      "last_status": 200,
      "last_error": null,
      "last_delivered_at": "2026-08-31T04:11:07.902Z",
      "next_attempt_at": "2026-08-31T04:11:07.902Z"
    }
  ],
  "status": "complete",
  "unavailable_shards": []
}
```

`delivery_state` is `IDLE`, `DELIVERING`, `BACKOFF`, `RETRYING`, `RETIRED`, or
`NOT_STARTED`. `RETIRED` means an operator ran `POST /admin/audit-export/decommission`:
no exporter owes this shard records and retention may purge them, so the row's
other fields are a frozen snapshot rather than live state.

`sink_configured` reports whether **the process serving this request** has a
sink installed, and nothing more. Read it carefully in a split deployment: an
API process that does not run the exporter reports `false` while export is
perfectly healthy on the worker fleet, so `false` on its own is not a fault.
Conversely `true` only tells you *this* process could export, not that the
process which actually ticks the scanner is configured.

The load-bearing signals for "nothing is exporting this shard" are
`pending_records` growing across two reads and `lag_seconds` rising, or a
`delivery_state` of `NOT_STARTED` that persists — all of which are properties
of the shared database rather than of whichever process answered.

An unreachable shard degrades the response to `"status": "partial"` rather than
failing the read.

---

## Redrive: recovering from sink-side data loss

Your SIEM lost a day. Rewind the cursor and Harvest re-exports:

```bash
curl -X POST https://app.example.com/api/harvest/admin/audit-export/redrive \
  -H 'Content-Type: application/json' \
  -d '{"shard": 0, "before": "2026-08-30T00:00:00Z"}'
```

`{"shard": 0, "to_seq": 4100}` rewinds to an exact sequence instead; supply
exactly one of `to_seq` or `before`. Records with `seq > to` re-export on the
next scanner tick, **byte-identical** to their first delivery — the export
sequence is never re-stamped — so your receiver's `(shard, seq)` dedup sees
exactly what it stored.

Three properties worth knowing:

- **A cursor can only ever move backwards.** A request that would advance it —
  or leave it exactly where it is, which includes replaying the same redrive
  twice — is refused with `400`, not applied. Advancing it would mark records
  delivered that never were, the exact gap this feature exists to make
  impossible.
- **`before` resolves conservatively.** It rewinds to one below the *lowest*
  sequence assigned to a record at or after that instant, never to the highest
  sequence before it. `occurred_at` is transaction start time, so commit order
  and timestamp order can disagree; anchoring this way means any skew makes the
  rewind reach *further back* (costing duplicate deliveries your receiver
  dedupes) rather than skipping records the operator asked for.
  That lowest sequence comes from *surviving* rows. Retention may have purged
  the earliest records at or after the instant. The response then sets
  `window_truncated` to `true` (issue #1508). Retention records the latest
  `occurred_at` it purges in `harvest_audit_purge_watermark`, and the redrive
  compares that value with the instant. The flag shows that a record at or
  after the instant is gone. It does not count the lost records. Shards that
  share a database share one watermark, so the flag can be `true` for a shard
  that lost nothing. Purges before the upgrade left no trace. A refused
  `before` request (`400`) names the loss too when the flag is set. `to_seq` does not need the flag: it names an
  exact position, so `already_purged_records` is exact for it.
- **The redrive is itself audited** (`audit_export.redrive`), so re-exporting is
  as auditable as the operations being exported. The rewind and its audit
  record are **one transaction on one connection** — the audit row is written
  through the very connection holding the cursor lock — so an
  applied-but-unaudited redrive is not representable. That row lands in the
  *target shard's* audit log rather than the default shard's, unlike every
  other audited route: it describes a shard-scoped mutation, and a second
  connection's insert would commit independently (breaking the atomicity) and
  could self-deadlock when the target *is* the default shard. It is exported by
  that shard's own exporter like any other audit record. The `target_id`
  records the shard *and* the requested position (`shard=0;to_seq=42`), since a
  redrive is the one operation here that can trigger a mass re-export. A
  refused redrive (`no-op`, unknown shard) is audited as `FAILED`: nothing
  moved, and the trail must not say otherwise.
- **It invalidates in-flight deliveries.** The rewind bumps the shard's claim
  epoch, so a batch already in flight cannot acknowledge over it.
- **The response says what it can actually deliver, not just what you asked
  for** (issue #1267). Retention does not take the cursor row's lock, so a
  sweep can read the cursor before this redrive rewinds it and purge part of
  the window the redrive is about to promise back. The `200` response carries
  `recoverable_records` — records in `(to, from]` that still exist, counted
  in the same transaction as the rewind — and `already_purged_records`, the
  rest of that window, gone before this redrive could reach it.
  `already_purged_records` is `0` on the common path, where nothing raced the
  rewind.

Only records still present in the audit table can be re-exported; a redrive
past the retention window returns whatever survives, and
`already_purged_records` in the response says how much that was.

---

## The write ledger of agent writes (epic #2972)

The write ledger records the writes of a durable agent for an auditor
(phase 5 of epic #2972). Each record is one resolved tool step: a call or
a compensation. The record also defines a timeout step and a cancel step,
and no engine path writes them yet. A record holds codes, ids, times and
keyed digests only. It never holds a payload, and never a plain SHA-256 of
a value. So the ledger is evidence, and not a second store of personal
data. [ADR 0023](adr/0023-write-reversibility.md) records the decision,
and the
[phase 5 record](design/DESIGN-2972-5-ledger-export.md) holds the design.

**It is not a Ledger profile.** A Ledger profile in `docs/ledger/`
describes one SQL statement of Harvest for the Ledger tool
([Ledger profiles](ledger/README.md)). The write ledger is a stream of
records about agent writes. The two share a word and nothing else. A
record is not a profile, and no profile describes a record.

The write ledger ships on Postgres and on SQLite, with the same tables, the
same record, the same digests and the same chain. It streams through the
machinery of the audit trail, as a second stream with its own cursor, its
own dense seq and its own keyed chain. The audit stream does not change:
its rows, its cursor, its seq and its chain bytes stay as they were. The
audit stream also runs on both backends. On SQLite the plugin exporter
streams the audit rows of the control file as shard `0`.

### Turning it on

The write ledger is off by default. `WriteLedgerConfig` is the switch.
Set it on each backend:

| Where | Call |
|---|---|
| Postgres, embedded | `HarvestBuilder::write_ledger(config)` |
| SQLite, embedded | `SqliteRuntime::set_write_ledger(Some(Arc::new(config)))` |
| `HarvestPlugin`, either backend | `HarvestPlugin::write_ledger(config)`. On SQLite the driver gives the config to the runtime of the control file and of each fleet tenant file. |

`autumn_harvest_agent::reversibility::ledger::write_ledger_config` builds a
config that names the four write-path activities of the agent:
`agent_tool_call`, `agent_tool_effect`, `agent_tool_reconcile` and
`agent_tool_compensate`. The names are reserved for a codes-only row of a
terminal timeout or cancel. No engine path reads them yet, on either
backend. Issue #3142 tracks that row.

```rust
use autumn_harvest::audit_chain::AuditChainKey;
use autumn_harvest::completion_callback::CallbackSecret;
use autumn_harvest::ledger_digest::LedgerRoot;
use autumn_harvest::write_ledger::{LedgerCode, WriteLedgerExport};
use autumn_harvest_agent::reversibility::ledger::write_ledger_config;
use autumn_harvest_plugin::audit_sink::ReqwestAuditSink;

let root = LedgerRoot::from_bytes(&root_bytes)?; // 32 bytes from your secret store
let sink = Arc::new(ReqwestAuditSink::new("https://siem.example.com/harvest/ledger"));
let export = WriteLedgerExport::new(sink, CallbackSecret::new(secret), AuditChainKey::new(chain_key)?)?;
let config = write_ledger_config(LedgerCode::new("root-2026")?, root)?.with_export(export);
let builder = HarvestBuilder::new().write_ledger(config);
```

- The root seals the digest key of each run. Keep it outside the database,
  as you keep the chain key. `LedgerRoot::from_bytes` takes exactly 32
  bytes. The store keeps only the root id beside each sealed key.
- `WriteLedgerConfig::with_accepted_root` keeps an earlier root, so that
  the keys it sealed still unseal. See
  [Root rotation](#root-rotation-and-retirement).
- `WriteLedgerConfig::with_export` attaches the stream. Without an export,
  the rows stay in the store, and no claim runs.

The switch decides what a run writes:

- **No switch.** No activity stages an entry. The run sends no ledger SQL
  and writes no ledger row. Its history, its activity results and its task
  timing keep the same bytes as before.
- **The switch with no export.** Each resolved step of a write-path
  activity writes one row, in the transaction that completes its attempt,
  beside the LLM cost ledger rows. No row streams.
- **The switch with an export.** The rows stream to the sink as well.

The switch adds no `WorkflowEvent` variant, no writer of `harvest_events`
and no patch id. A ledger write changes no decision, so it does not depend
on the reversibility mode. With reversibility `Off`, history holds no
outcome kind and no class, so those fields are `null`.

### Which steps write a row

| Step | Row |
|---|---|
| A call that completes, on the live path or the durable-op path | One `call` row, with both digests. |
| A transactional commit | One `call` row, in the commit of the activity. |
| A local activity | One `call` row, in the transaction of its completion event. |
| A reconcile of an unknown outcome | One `call` row for the reconcile. The first call has its own row. |
| A compensation | One `compensation` row, with no digest. It creates no key. |
| A failed attempt, a lost lease, a replay, a fork or a reset copy | None. |
| A terminal timeout or a cancel | None yet, on either backend. The `timeout` and `cancel` steps exist in the record, and no engine path writes them yet (issue #3142). |

### What a record holds

The extension `harvest_write_ledger` holds the entry. Each unset field is
`null`, never omitted, and each list is `[]`. So a receiver sees one
object shape. A code is 1 to 64 bytes of `a-z`, `0-9`, `_`, `.`, `:` and
`-`. A tool name and a call id are 1 to 128 bytes of `A-Z`, `a-z`, `0-9`,
`_`, `.`, `:`, `/` and `-`. A list holds at most 16 entries.

| Field | What it holds |
|---|---|
| `execution_id` | The run. Its key signs the digests. |
| `activity_id` | The activity invocation that resolved the step. |
| `activity_type` | The registered type of that activity, such as `agent_tool_call`. |
| `attempt` | The attempt of the activity that resolved the step. |
| `step` | `call`, `compensation`, `timeout` or `cancel`. |
| `occurred_at` | When the activity staged the entry, by the wall clock of the worker. The completion event comes later, in the commit of the attempt, so the two times differ by the commit latency. |
| `call` | The run, the step and the provider call id of the call. A compensation names the call that it compensates. |
| `tool` | The name of the tool. `null` when the name is not a valid id, or when it does not resolve to a tool of the mandate that the harness knows. The model chooses the name, so an unknown name can hold personal data. |
| `outcome` | The outcome kind: `effect`, `no_effect`, `unknown`, `awaiting_authorization` or `other`. |
| `unknown` | For an `unknown` outcome: the cause, whether a reconcile can resolve it, and the attempt. |
| `class` | The recorded class: the scope, the class, the declared class, the kind of the basis, and the `retriable` and `confined` flags. The basis is `declared`, `capability_derived`, `harness_verified`, `probed` or `unknown`, never the evidence text of a `probed` basis. |
| `residue` | The residues that the call left. Each is a tag, an object with a `kind` and a `code`. The `code` is `null` when the tool gave none, or when its code failed the check. |
| `irreversible` | The irreversible effects that the call reports, as tags. |
| `violations` | The breaches of the tool contract that the harness found, as codes. |
| `waiver` | The kind of the waiver that lowered the cell. It stays `null` today, because the activity input carries no waiver. |
| `compensation` | The status of a compensation step, as a tag, such as kind `restored`. |
| `input_digest` | The keyed digest of the tool arguments. A `call` step only. |
| `output_digest` | The keyed digest of the tool result. A `call` step only. |
| `truncated` | `true` when a source list held more than 16 entries, so some codes are missing. |

The extension also holds `stream`, the stamp of the export claim: the
stream id, the shard, the seq, `chain_prev` and `chain_hash`.

`WriteLedgerRecord::check` refuses a decoded record whose OCSF fields
disagree with its extension, and a digest on a step other than `call`. Run
it before you act on a record.

### The OCSF shape

A record is an OCSF `API Activity` event with the `ai_operation` profile.
Each top-level field is a projection of the extension:

| OCSF field | Value |
|---|---|
| `class_uid` / `class_name` | `6003` / `API Activity` |
| `category_uid` / `category_name` | `6` / `Application Activity` |
| `activity_id` / `activity_name` | `99` (`Other`) / the step, such as `call` |
| `type_uid` / `type_name` | `600399` / `API Activity: Other` |
| `severity_id` / `severity` | `1` / `Informational` |
| `status_id` / `status` | `1` `Success` for `effect`, `2` `Failure` for `no_effect`, `0` `Unknown` for `unknown` or no outcome, `99` `Other` for any other code |
| `status_code` | The outcome code, or `null` |
| `time` | `occurred_at`, in epoch milliseconds |
| `metadata.version` | `1.10.0` |
| `metadata.product` | name `autumn-harvest`, vendor `autumn-foundation` |
| `metadata.profiles` | `["ai_operation"]` |
| `metadata.extensions` | One entry: name `harvest_write_ledger`, uid `"999"`, version `"1"` |
| `metadata.log_name` | `harvest_write_ledger` |
| `metadata.uid` | `<stream>:<shard>:<seq>` |
| `metadata.sequence` | The seq |
| `metadata.correlation_uid` and `ai_agent.uid` | The execution id |
| `api.operation` | The tool, or the activity type when the step has no tool |
| `api.service.name` | The activity type |
| `ai_capability` | `{"name": <tool>, "type": "tool"}`, or `null` |
| `actor.app_name` | `autumn-harvest` |
| `src_endpoint`, `ai_model` | `null`: no event of the step names them |

The extension uid `"999"` is a private id, not one that OCSF assigned.
Match an extension on its name, `harvest_write_ledger`.

### The keyed digests

A `call` row carries `input_digest` and `output_digest`. The input is the
JSON bytes of the tool arguments. The output is the result text that the
model reads. Each digest is an HMAC-SHA256 under a key of the run, never a
plain hash:

```text
digest = HMAC-SHA256(run_key,
    "harvest-write-ledger-digest-v1" || u8 len(role) || role
    || u64be len(value) || value)
```

The role is `tool_args` for the input and `tool_result` for the output. A
digest is 64 lowercase hex characters on the wire.

- The run key is 32 random bytes from the OS RNG. It is never derived from
  run data, never logged, never exported and never in `Debug` output.
- The engine creates the key in the first transaction that has a value to
  digest. A compensation row has none, so it creates no key.
- The store keeps the key sealed:
  `key XOR HMAC-SHA256(root, "harvest-write-ledger-seal-v1" || exec_id)`,
  where `exec_id` is the 16 bytes of the execution UUID. A database copy, a
  backup or a SQLite replica alone cannot test a guess against a digest.
- The holder of the root and the store can test a guess. Compare digests
  in constant time, as `LedgerKey::matches` does.
- The domain tags keep the digest, the seal, the ledger chain and the audit
  chain apart, so a value under one never verifies under another.

A plain SHA-256 of an email address or an amount yields to a dictionary.
A keyed digest does not, while its key stays secret.

#### Root rotation and retirement

The active root seals each new key. A key row never changes, so a rotation
does not seal an old key again. Keep the old root with
`with_accepted_root` while its runs live. A key whose root is in neither
list stays sealed: its run records later rows with no digest. So retiring
a root shreds every key that it sealed.

### Where it runs

- **Postgres.** The audit export checker of each shard runs the ledger pass
  after the audit pass, under the same fence. It claims in one transaction,
  delivers with no lock and applies under the claim epoch.
- **SQLite runtime.** An embedded app calls
  `SqliteRuntime::export_write_ledger_once` on its own cadence. The
  `claim_write_ledger_export`, `apply_write_ledger_export` and
  `release_write_ledger_export` methods split the same steps.
- **SQLite plugin.** A pump claims and applies on the driver task and
  delivers on its own task, at the driver tick. The control file streams as
  `harvest_write_ledger`. Each fleet tenant file streams as
  `harvest_write_ledger:tenant:<id>` or `harvest_write_ledger:slot:<n>`, with
  its own seq from 1. A tenant id over 36 bytes does not fit a stream id.
  That file records its ledger, and the plugin logs an error and streams
  nothing from it.

The stream options are on `WriteLedgerExport`:

- `sink` is any `WriteLedgerSink`. The plugin's `ReqwestAuditSink`
  implements it as well as `AuditSink`.
- `signing_secret` signs each body. An empty secret is refused.
- `chain_key` is an `AuditChainKey`. It is required. Rotate it with
  `with_accepted_key`, as for the audit chain.
- `with_batch_size`, `with_lease` and `with_backoff` tune the stream. They
  have the defaults of the audit export.
- `try_build` refuses a ledger sink whose endpoint equals the audit webhook
  URL. Give each stream its own URL.
- The build does not check the ledger sink URL against an allowlist, as it
  does for the audit webhook. Use HTTPS, and a host that you control.

The ledger has no redrive, decommission or status route yet. The audit
cursor keeps its own routes.

### One live cursor per database

A ledger row names no shard, so one cursor stamps every row of a database.
Each store keeps that rule:

- **Postgres.** A shard checker creates its cursor row only when the
  database has no other live cursor. A database-wide advisory lock
  serializes that check, and the check runs under READ COMMITTED, so two
  first ticks never both create a cursor. A provisioning inside a caller
  transaction at another isolation level fails with
  `ProvisionIsolation`. A new cursor starts with its `last_acked_seq` at
  the highest stamped seq, so it never sends those rows again. An operator
  insert can still leave two live cursors. Then the one with the lower
  `(stream_id, shard_id)` exports. The other claims nothing and logs a
  warning with the refusal `SharedDatabase`.
- **SQLite.** Each file draws a random shard once, when the file is
  created, and keeps it in `harvest_write_ledger_file`. A file that a fleet
  deletes and creates again under the same tenant id gets a new shard, so
  the receiver never sees one `(stream, shard, seq)` twice.
- **A new stream id.** A cursor with a new stream id waits while the old
  cursor is live. Call `retire_export_cursor` on Postgres, or
  `SqliteRuntime::retire_write_ledger_cursor` on SQLite, to retire the old
  cursor. The new cursor then starts after the rows that the old one
  stamped.
- **A restore.** A restore of the database to an earlier time also rewinds
  the cursor. The store then stamps a seq again that the receiver already
  holds, with other bytes. Retire the cursor after such a restore, and
  start a new stream id.

The plugin wakes a SQLite fleet tenant file for its due work. It sends the
ledger backlog of that file before it closes the file. A file that closes
with an unsent backlog records a wake for its next attempt, so the rows
stream without a new run.

### Storage growth

No retention path deletes a ledger row, on either backend. A deleted row
would leave a gap that the verifier reports. So the ledger grows by one row
for each resolved step, and the rows of a purged run stay.

- Size the table from your own rows. On Postgres,
  `pg_total_relation_size('harvest_write_ledger')` divided by the row count
  gives the bytes for each row, with its indexes.
- Multiply that by the resolved tool steps that you expect for each day.
- A key row goes with its run, so the digests of a purged run cannot be
  tested again.
- An operator purge of old rows is not built yet (issue #3141). A manual `DELETE` of
  stamped rows shows as a `Gap` finding. Retire the cursor and start a new
  stream id before such a delete, so the verifier of the new stream sees no
  gap.

### The wire format

The body is JSON lines: one `WriteLedgerRecord` per line, in seq order.

| Header | Value |
|---|---|
| `X-Harvest-Signature` | `sha256=<hex>`: HMAC-SHA256 of the body under the signing secret |
| `X-Harvest-Timestamp` | the delivery time, RFC 3339 |
| `X-Harvest-Ledger-Stream` | the stream id |
| `X-Harvest-Ledger-Shard` | the shard; each SQLite file draws its own shard when it is created |
| `X-Harvest-Ledger-First-Seq` | the lowest seq of the batch |
| `X-Harvest-Ledger-Last-Seq` | the highest seq of the batch |

Delivery is at least once. A receiver dedupes on `(stream, shard, seq)`. A
retry of a batch sends the same bytes, because the claim stamps a row once.

### The ledger chain

Each record carries `chain_prev` and `chain_hash`:

```text
chain_hash = HMAC-SHA256(chain_key,
    "harvest-write-ledger-chain-v1" || chain_prev || canonical(record))
```

The first `chain_prev` of a shard is 32 zero bytes. `canonical(record)` is a
list of length-prefixed fields. Each length is a big-endian `u32`, and
`0xFFFFFFFF` marks an absent field. Each field is UTF-8 text:

- A number is decimal text. An id of a run or an activity is the
  hyphenated lowercase UUID.
- The time is `occurred_at` in microseconds since the Unix epoch.
- The flags are one decimal number of bits: `1` retriable, `2` confined,
  `4` reconcilable and `8` truncated.
- A tag with no code is its kind. A tag with a code is its kind, `=`, and
  its code. A list joins its tags or codes with one space. An empty list is
  a present field of length 0.
- A digest is 64 lowercase hex characters.

The fields are, in order:

1. the encoding tag `harvest-write-ledger-entry-v1`;
2. the stream id, the shard and the seq;
3. the execution id, the activity id, the attempt, the step, the activity
   type and the time in microseconds;
4. the call execution id, the call step, the call id and the tool;
5. the outcome, the unknown cause and the unknown attempt;
6. the class scope, the class code, the declared class and the class basis;
7. the flags, the residue, the irreversible tags and the violations;
8. the waiver, the compensation, the input digest and the output digest.

A receiver with the chain key recomputes each link from the record alone.
The chain runs over the keyed digests, never over a payload. The domains
differ from the audit chain domains, so a ledger link never verifies as an
audit link under one key. The chain never covers `harvest_events`. A later
encoding gets a new tag, so an old link never changes.

The cursor keeps a checkpoint under a MAC with the domain
`harvest-write-ledger-checkpoint-v1`, bound to the stream id and the shard.
A claim extends only a checkpoint that a configured key signed. Otherwise
it stamps nothing, so no seq is used, and it logs an error. An operator
then calls `reanchor_export_chain`, or
`SqliteRuntime::reanchor_write_ledger_chain` on SQLite. It starts a new
chain after the stamped rows. A rotation keeps each old link: the old key
verifies the old links, and the new key signs the new ones.

`verify_export_chain` (both stores) and
`SqliteRuntime::verify_write_ledger_chain` report a gap, a changed row, a
broken link, a moved head and a restored older chain, as the audit verifier
does. The ledger has no retention of rows, so each gap is a finding.

### Erasure and the digest key (issue #3075)

The erasure rule: **erasure destroys the digest key of the run, and never
changes a ledger record.** A live key lets its holder test a guess against
a digest. A destroyed key lets nobody do that again.

- **Postgres.** Erasure destroys the key of each erased execution: a run
  with its row, a run that only a summary keeps, and each child on the same
  shard or on another shard.
- **SQLite.** Erasure destroys the key of each erased execution in the
  same way: a run with its row, a run that only a summary keeps, and each
  child. `SqliteRuntime::destroy_write_ledger_key` destroys the key of one
  run on its own. Under `HarvestPlugin`, call
  `HarvestSqlite::destroy_write_ledger_key`.
- A marker with no key material stays. A later attempt of the run then gets
  no key and records rows with no digest.
- No ledger row changes, stamped or not. A delivered record cannot be
  recalled, and the chain shows a changed row as a break. So the chain still
  verifies after an erasure.
- After an erasure, the live store holds no copy of the sealed key. The
  root alone unseals nothing, so nobody can reverse or recompute an old
  digest from the live store and the root.
- A copy of the store from before the erasure still holds the sealed key:
  a backup, a replica, a WAL archive or a point-in-time restore. That copy
  and the root together unseal the key. So the guarantee holds once those
  copies expire, or once the root is retired from the accepted list.
- On SQLite the delete runs with `secure_delete` on, so the freed page
  holds zeros. A WAL frame from before the erasure keeps the sealed key
  until the next checkpoint resets the log. Under a fleet replica, the
  shipped frames keep it until the replica history expires.
- On Postgres the deleted row stays as a dead tuple until `VACUUM` reclaims
  it, and in the WAL archive and the base backups.
- A fleet restore to a time before the erasure brings the live key back.
  Destroy the key again after such a restore.
- A retention purge and a demotion to a summary delete the key with the
  run, on both backends. A fleet delete removes the SQLite file, and the key
  with it.

## Out of scope

- **Exactly-once delivery.** At-least-once is the contract; receivers dedupe on
  `(shard, seq)`, matching #605.
- **Tamper evidence before a row is sequenced.** The optional
  [audit hash chain](#the-audit-hash-chain) (issue #1838) makes sequenced rows
  tamper-evident at rest. A row deleted **before the exporter sequences it**
  never receives a sequence or a link. That covers the window between the
  audited action and the next scanner tick, and the backlog during a sink
  outage. The surviving rows are stamped densely, so there is no hole to
  detect. Tamper evidence begins when a record is sequenced, not when it is
  written. Keep the export healthy to keep that window short.
  [ADR 0004](adr/0004-security-extras.md) explains why the chain is not
  stamped at insert time.
- **Exporting workflow event history.** That is `HistoryArchiver` (#345). This
  is the audit trail only.

---

## See also

- `docs/runbooks/audit-trail.md` — what is audited and why.
- `docs/completion-callbacks.md` — the #605 pattern this replays.
- `docs/security-posture.md` — mounting the management API safely.
- `docs/cross-region-dr.md` — why the sequence is not a Postgres sequence.
