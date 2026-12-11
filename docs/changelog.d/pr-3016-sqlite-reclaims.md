## SQLite: count reclaims in `ActivityContext::earlier_starts()` (issue #3016)

Part of epic #2972, phase 2 ("the unknown outcome"), fault path P3 and
risk R2 of `docs/design/DESIGN-2972-2-unknown-outcome.md` (option O6).
Before this change, a SQLite crash re-run read `earlier_starts() == 0`.
The open put each `RUNNING` task back to `PENDING` with no counter, and a
reclaim consumes no attempt. So an agent tool could not see that its
earlier start may have run.

What shipped:

- `harvest_tasks.reclaims INTEGER NOT NULL DEFAULT 0`, in the base schema
  and as an additive `schema::migrate` step. An older file gains the
  column on open, and an existing row reads `0`.
- `reclaim_orphaned_running` (the open) and `reclaim_running_for_execution`
  (the start of a drive) add 1 to `reclaims` on each row that they flip.
  A retry requeue and a finish keep the count, so it never goes back.
- The claim reads the column. The worker sets
  `with_earlier_starts(attempt + reclaims)`. A re-run after a crash or a
  dropped drive reads at least `1`, and its `attempt` stays the same.
- The Ledger plan page of the three changed statements is regenerated
  with `cargo xtask audit ledger-census plan-sqlite`. The census artifact
  carries the new statement text, the new `ALTER` and the existing reclaim
  probe, which it had missed.

Invariants: no new `WorkflowEvent` variant and no Postgres migration. The
SQLite task table is not append-only, so no guard changes. The count is
activity-side, and no event records it, so replay bytes do not change.

Tests:

- `schema.rs`: `migrate_adds_the_reclaim_count` and
  `a_fresh_table_has_the_reclaim_count_and_migrate_keeps_it`.
- `queue.rs`: `each_reclaim_counts_on_the_rows_that_it_flips` and
  `the_claim_reads_the_reclaim_count`.
- `tests/integration/activity_context.rs`: `earlier_starts` is 0 on a
  first claim, and `(attempt, earlier_starts)` is `(1, 1)` after a dropped
  drive and after a crash and reopen.
- Conformance scenario `earlier_starts_counts_a_reclaim`: a first claim
  reads 0, and a claim after a reclaim reads at least 1, on Postgres and
  on SQLite. A new `Step::Reclaim` stops the Postgres worker while the
  body waits, or drops the SQLite drive. A new `Scenario::output` makes
  each backend complete with a named value. The Postgres case of an
  unstarted release stays in the core suite of issue #3015.
