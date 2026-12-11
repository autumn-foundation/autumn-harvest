# Design — reversibility of agent writes, phase 5: write ledger export

This record is phase 5 of the
[write-reversibility design](DESIGN-2972.md), the hub.
[ADR 0023](../adr/0023-write-reversibility.md) records the decision. The hub
holds the shared model, the corrections, the conflicts and the phase index.
Where this record and the hub differ, the hub wins.

Tracking issue: #2972. This record read the facts below at commit `6c94681`.

**Phase 5 adds no new `WorkflowEvent` variant and no writer of
`harvest_events`.** It needs its own Postgres migration
([section 5.2](#52-storage)). That migration follows the naming and lock
rules of `CLAUDE.md`. Phase 5 is Postgres-only. A run that does not opt in
and meets no fault records the same bytes as before.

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
- `audit_export` has no SQLite counterpart.

## 3. Options and decisions

The [hub options](DESIGN-2972.md#05-options-and-decisions)
record no option row for phase 5. The decisions of this phase are in
[section 5](#5-design). [Open question 26](#11-open-questions) keeps the
storage choice open.

## 4. Reverse brainstorm

| # | Failure | Answer | Phase |
|---|---|---|---|
| R29 | An export becomes a second store of personal data. | The export carries keyed digests and codes, never payloads. Erasure destroys the per-execution digest key, so nobody can reverse or recompute a digest ([section 5](#5-design)). | 5 |

The [hub index](DESIGN-2972.md#06-reverse-brainstorm-how-can-this-design-fail)
lists the records that own the other rows.

## 5. Design

### 5.1 Write ledger export

This export is not a Ledger profile of `docs/ledger/`. Those profiles cover
SQL. The export is opt-in. It reuses the `audit_export` sink and scanner,
and it chains its stream with the existing keyed HMAC. It never chains
`harvest_events`, because both sanctioned writers rewrite `event_data`.

- The intent is `ActivityScheduled`. The outcome is a fold over appended
  events.
- A record carries keyed digests, kinds, classes, residue codes, the waiver
  and `proven_at` with `canary_id`. It carries no payload.
- The shape follows an existing OCSF class with the `ai_operation` profile.
  Class, residue and waiver go in an extension.

### 5.2 Storage

`audit_export` streams `harvest_audit_log` only
([section 2](#2-facts-found-before-the-plan)). That table refuses a
`source` outside `api`, `cli` and `ui`, and it has no column for this
record. So phase 5 needs its own Postgres migration:

- It either widens `harvest_audit_log` or adds a sibling table that the
  exporter streams. [Open question 26](#11-open-questions) keeps the choice
  open.
- Its directory name takes a second-precision prefix from
  `date -u +%Y%m%d%H%M%S` at the moment of creation.
- It sets `SET LOCAL lock_timeout = '5s'` before any `ALTER` of
  `harvest_audit_log`.
- Each new insert gets a Ledger profile.
- Phase 5 is Postgres-only, because `audit_export` has no SQLite
  counterpart.

### 5.3 Erasure

Harvest cannot recall a delivered record, and the chain shows a deleted row
as a gap and a changed row as a break (`audit_chain.rs:24-27`). So erasure
never touches an exported record:

- Each digest is an HMAC under a per-execution key, never a plain SHA-256.
  A plain digest of an email address or an amount yields to a dictionary.
- The chain runs over the keyed digests.
- Erasure of the execution destroys its digest key. The chain still
  verifies. After that, nobody can reverse or recompute a digest.

## 6. Replay and upgrade

Phase 5 adds no new `WorkflowEvent` variant and no writer of
`harvest_events`. The two sanctioned rewriters stay the only ones
([hub section 2.4](DESIGN-2972.md#24-no-new-event-rewriter)).
The [hub patch table](DESIGN-2972.md#22-patch-ids) lists no
patch id for phase 5.

The [hub invariant notes](DESIGN-2972.md#3-invariant-notes)
name phase 5 in three rows:

- Postgres migration: phases 0 to 4 add none. Phase 5 needs one, under the
  naming and lock rules of [section 5.2](#52-storage).
- Ledger profiles: no Postgres query text changes before phase 5. Phase 5
  adds a profile for each new insert.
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
| `crates/autumn-harvest/tests/integration/write_ledger_export_db_tests.rs` (new) | The export carries no payload and no plain digest. The keyed chain verifies after erasure. The old digests no longer match any recomputation. | 5 |

## 10. Gate and what it ships

- Ships: the opt-in export of [section 5](#5-design), Postgres only.
- Ships: its own Postgres migration and Ledger profiles, under the rules of
  [section 5.2](#52-storage).
- Gate: the phase 5 row of [section 9](#9-tests).
- Risk retired: auditable evidence with no second store of personal data.

Phase 5 also passes the audits of the
[hub phased plan](DESIGN-2972.md#61-audits-every-phase-passes).

## 11. Open questions

The hub keeps the numbers of the open questions. This record owns this one.

**26.** Does phase 5 widen `harvest_audit_log`, or add a sibling table that
the exporter streams? Either one needs a Postgres migration.
