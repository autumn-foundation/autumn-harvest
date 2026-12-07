# 🏛️ Keystone [deferred]: raise the documented Postgres floor (trigger: 2026-11-12 PG14 end of life, or a first feature outside the partitioned layout that needs SQL newer than 12)

> **Decided (2026-12-07).** The maintainer chose to raise the floor to 13+.
> The README, `skills/SKILL.md` and `docs/performance.md` now state 13+. The test
> harnesses keep their version-neutral cleanup, so an older local server still
> leaks no database. The migration comments that cite 12 are left as written,
> because those migrations have shipped.

> **Closed (2026-12-07, Keystone).** The deferral no longer holds. Its own test
> said either result of the tier 3 run closes the question. Assay #18 gave a
> failure, so the default path "keep 12+" is refuted as written.
>
> - Trigger 1 (2026-11-12) passed on that date. No owner was assigned.
> - Trigger 2 has not fired. Git shows 55 core migrations added since
>   2026-10-12. A grep of every core migration finds no PG 13+ syntax from the
>   list below. Three of the 55 add a `gen_random_uuid()` default. So the
>   surface of the assay #18 defect grew from 23 to 26 uses, in 17 files.
> - Trigger 3 has not fired. The repository records no customer or contract.
>
> The smallest step that preserves every contract ships with this update. The
> README keeps "12+" and states the measured `pgcrypto` condition. No operator
> loses support. Whether to raise the floor to 13+ narrows a stated
> requirement, so it is the maintainer's choice. It is still a two-way door:
> one docs edit, reversal under one engineer-day. The engine fix in assay #18
> option 3 (`throttle.rs` omits `id`) is independent and fixes S4 only.
>
> Reproduce the trigger 2 check from the repository root:
>
> ```sh
> git log origin/trunk-dev --since=2026-10-12 --diff-filter=A --name-only \
>   --format= -- 'crates/autumn-harvest/migrations/*/up.sql' \
>   'autumn-harvest/migrations/*/up.sql' | sort -u
> git grep -n -i -E 'NULLS NOT DISTINCT|MERGE INTO|range_agg|multirange|date_bin' \
>   HEAD -- 'crates/autumn-harvest/migrations/*/up.sql'
> git grep -n -i -E 'CREATE OR REPLACE TRIGGER|string_to_table|JSON_TABLE|any_value' \
>   HEAD -- 'crates/autumn-harvest/migrations/*/up.sql'
> git grep -c gen_random_uuid 9297ecc -- '*/migrations/*/up.sql'
> git grep -c gen_random_uuid HEAD -- '*/migrations/*/up.sql'
> ```

> **Update (2026-11-16).** Assay #18 (`docs/assays/0018-postgres-12-pgcrypto-schema.md`)
> measured a PG 12 failure. A harvest install outside `public` fails with
> `gen_random_uuid() does not exist` in two of four setups. PG 14 and PG 16 pass. So
> "12+" holds only when the `pgcrypto` schema is on every harvest search path.
> Trigger 1 passed on 2026-11-12 with no owner.

> **Update (2026-10-19).** Assay #15 (`docs/assays/0015-postgres-12-floor.md`) ran
> part of the evidence this record asked for. All 139 core migrations in
> `crates/autumn-harvest/migrations` apply on PG 12.22 and PG 14.24, and the schema matches
> PG 16. The assay does not cover the two migrations in `crates/autumn-harvest-plugin/migrations`
> or engine query paths. The record still stands: "12+" holds for the core schema and
> stays untested above it.

**Status:** deferral record. No RFC, no code change, no architecture review needed.
**Date:** 2026-10-12. **Scope:** `README.md` Requirements, `docs/partitioned-events.md`, `.github/workflows/ci.yml`.

## Decision left open

Should the README's "Postgres 12+" floor move up? Postgres 12 and 13 are already past
vendor end of life. Postgres 14 reaches end of life on 2026-11-12. PostgreSQL's own
versioning policy publishes these dates.

## Evidence

- Tier 4: the PostgreSQL project publishes the end-of-life dates above. Nothing in the repo
  records a signed contract or customer requirement for any Postgres version.
- Tier 2, run on `trunk-dev` at `9297ecc`: the README states that CI runs Harvest's own DB
  suites on Postgres 16 only. About 220 suites request `.with_tag("16")`.
  Postgres 12 to 15 are untested, so "12+" is a claim with no test behind it.
- Tier 2: no migration or engine SQL requires syntax newer than 12. The only
  `NULLS NOT DISTINCT` hits (PG 15 syntax) are catalog checks in `partition.rs`, not
  schema. The 24 `gen_random_uuid()` uses rely on the `pgcrypto` extension created in the
  initial migration. The partitioned layout already states a PG 14 floor
  (`docs/partitioned-events.md`, "Postgres version").
- No incident, support, or cross-team cost from the floor exists in the repo. The repo has
  no operational history (tier 1), so there is no data on which versions operators run.

## Do nothing for 12 months

The README keeps an untested claim. No dated fact makes that claim break before launch,
and nothing in git shows a cost paid today. Deferring costs a documentation inaccuracy and
nothing else.

## Door class

Two-way. Raising a documented floor is a docs edit plus a CI matrix entry. Reversal costs
well under one engineer-week. The implementing team decides it in a PR description.
It does not clear the impact floor for an RFC.

## Default path

Keep "12+". Do not widen CI. Do not drop support by decree.

## Seam kept open

`SELECT version()` is not read anywhere in the engine, so no runtime gate depends on the
floor. A floor change touches only docs and the CI image tags.

## Trigger to revisit

Revisit on the first of:

1. 2026-11-12, when PG14 reaches end of life. **Owner: unassigned.** A dated trigger needs
   a named owner to bind. Assign one in the issue tracker.
2. A PR that needs SQL newer than 12 outside the partitioned layout.
3. A customer or contract naming a Postgres version.

## Cheapest evidence to gather first (tier 3, under one day)

Run the core DB suite once against `postgres:12` and once against `postgres:14` in a
throwaway CI job. Exclude fixtures that deliberately need newer SQL. `event_partitioning_tests`
runs `CREATE UNIQUE INDEX ... NULLS NOT DISTINCT`, which needs PG 15 or later, and the
partitioned layout already requires PG 14. Judge each failure by whether the engine path
under test needs newer SQL. A failure in the supported non-partitioned engine turns "12+"
into a measured false claim. A pass makes it a tested one. Either result closes the
question without an RFC.
